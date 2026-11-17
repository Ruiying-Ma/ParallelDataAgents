"""Physical-plan access: EXPLAIN parsing, per-node accessors, and SQL-AST helpers.

Everything here reads the plan produced by ``EXPLAIN (FORMAT json)`` (root
operator dict with ``name`` / ``children`` / ``extra_info``) or the parser AST
from ``json_serialize_sql``. No execution.
"""
from __future__ import annotations

import json
import re


# ── EXPLAIN tree ─────────────────────────────────────────────────────────────

def explain_tree(conn, sql):
    """Physical plan of ``sql`` as parsed JSON (root operator node)."""
    try:
        conn.execute("PRAGMA explain_output='physical_only'")
    except Exception:
        pass
    js = conn.execute("EXPLAIN (FORMAT json) " + sql).fetchall()[0][1]
    tree = json.loads(js)
    while isinstance(tree, list) and tree:
        tree = tree[0]
    return tree


def walk(root):
    """Yield every operator dict in the tree (named nodes and containers alike)."""
    stack = [root]
    while stack:
        node = stack.pop()
        if isinstance(node, list):
            stack.extend(node)
        elif isinstance(node, dict):
            yield node
            for v in node.values():
                if isinstance(v, (list, dict)):
                    stack.append(v)


# ── per-node accessors ───────────────────────────────────────────────────────

def op_name(node):
    return (node.get("name") or "").strip().upper()


def extra(node):
    ei = node.get("extra_info")
    return ei if isinstance(ei, dict) else {}


def card(node):
    """Estimated OUTPUT cardinality of one node, or ``None``. DuckDB 1.x keeps
    this in ``extra_info['Estimated Cardinality']`` (top-level key is null)."""
    v = extra(node).get("Estimated Cardinality")
    try:
        return int(v)
    except Exception:
        return None


def child_cards(node):
    return [c for c in (_child_card(x) for x in (node.get("children") or []))
            if c is not None]


def _child_card(x):
    return card(x) if isinstance(x, dict) else None


def card_in(node):
    """Rows entering the node: sum of child output cards, or its own card if leaf."""
    ch = child_cards(node)
    if ch:
        return sum(ch)
    return card(node) or 0


def card_out(node):
    """Rows the node emits (own estimated card; falls back to max child)."""
    c = card(node)
    if c is not None:
        return c
    ch = child_cards(node)
    return max(ch) if ch else 0


def card_lr(node):
    """(build_rows, probe_rows) = (smaller, larger) child cardinalities."""
    ch = child_cards(node)
    if not ch:
        return 0, 0
    return min(ch), max(ch)


def projections(node):
    """List of output-expression strings from ``extra_info['Projections']``."""
    p = extra(node).get("Projections")
    if isinstance(p, str):
        return [p]
    return list(p) if isinstance(p, (list, tuple)) else []


def ncols(node):
    """Number of columns the node outputs (best-effort). Projections count, else
    the number of distinct column refs in extra_info, else a small default."""
    p = projections(node)
    if p:
        return len(p)
    names = set()
    for v in extra(node).values():
        names.update(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", str(v)))
    return max(len(names), 1) if names else 4


def table_name(node):
    """Base table of a scan (unqualified), or ``None``."""
    t = extra(node).get("Table")
    if not t:
        return None
    return str(t).replace('"', "").split(".")[-1]


def aggregates(node):
    a = extra(node).get("Aggregates")
    if isinstance(a, str):
        return [a]
    return list(a) if isinstance(a, (list, tuple)) else []


def limit_n(node, default=100):
    """The N of a TOP_N (from ``extra_info['Top']``), else a default."""
    try:
        return max(int(re.findall(r"\d+", str(extra(node).get("Top")))[0]), 1)
    except Exception:
        return default


# ── expression cost (per tuple, in c_mem units) ──────────────────────────────

def expr_cost(text, consts):
    """Per-tuple cost E(expr): token count (column refs + operators + calls)
    times c_mem. Empty/absent expression costs one memory touch."""
    if not text:
        return consts.c_mem
    if isinstance(text, (list, tuple)):
        text = " ".join(str(t) for t in text)
    toks = re.findall(r"[A-Za-z_][A-Za-z0-9_]*|[<>=!+\-*/]+", str(text))
    return max(len(toks), 1) * consts.c_mem


def condition_text(node):
    e = extra(node)
    return e.get("Conditions") or e.get("Expression") or ""


def order_text(node):
    return extra(node).get("Order By") or ""


# ── SQL AST helpers (for group / distinct columns) ───────────────────────────

def _ast(conn, sql):
    return json.loads(conn.execute("SELECT json_serialize_sql(?)", [sql]).fetchone()[0])


def _colrefs(node, out):
    if isinstance(node, dict):
        if node.get("type") == "COLUMN_REF":
            names = node.get("column_names") or []
            if names:
                out.append(names[-1])
        for v in node.values():
            _colrefs(v, out)
    elif isinstance(node, list):
        for v in node:
            _colrefs(v, out)


def group_columns(conn, sql):
    """Base column names appearing in any GROUP BY (parser-level; [] on failure)."""
    try:
        ast = _ast(conn, sql)
    except Exception:
        return []
    cols = []

    def go(n):
        if isinstance(n, dict):
            if n.get("type") == "SELECT_NODE":
                for ge in (n.get("group_expressions") or []):
                    _colrefs(ge, cols)
            for v in n.values():
                go(v)
        elif isinstance(n, list):
            for v in n:
                go(v)

    go(ast)
    return cols


def distinct_agg_column(conn, sql):
    """Column inside a ``COUNT(DISTINCT x)``-style aggregate, or ``None``."""
    try:
        ast = _ast(conn, sql)
    except Exception:
        return None
    found = [None]

    def go(n):
        if isinstance(n, dict):
            if n.get("type") == "FUNCTION" and n.get("distinct"):
                cols = []
                _colrefs(n.get("children") or [], cols)
                if cols:
                    found[0] = cols[-1]
            for v in n.values():
                go(v)
        elif isinstance(n, list):
            for v in n:
                go(v)

    go(ast)
    return found[0]


def colrefs_in(text):
    """Distinct identifier-looking tokens in a plan expression string."""
    if isinstance(text, (list, tuple)):
        text = " ".join(str(t) for t in text)
    return list(dict.fromkeys(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", str(text or ""))))


# ── CTE-optimizer control + query extraction (for the loop estimate) ──────────

# Passes to disable so a "WITH base AS (body) q" plan keeps the CTE barrier:
# cte_inlining would splice the body into q (no clean subtree), and
# cte_filter_pusher would push q's filters into the body (distorting both).
CTE_DISABLE = "cte_inlining,cte_filter_pusher"

_CTE_NODES = {"CTE", "MATERIALIZED_CTE", "RECURSIVE_CTE"}


def get_disabled_optimizers(conn):
    try:
        return conn.execute(
            "SELECT current_setting('disabled_optimizers')").fetchone()[0]
    except Exception:
        return None


def set_disabled_optimizers(conn, value):
    """Set (or restore) the connection's disabled_optimizers list. ``None`` is
    treated as the empty list."""
    try:
        conn.execute(f"SET disabled_optimizers='{value or ''}'")
    except Exception:
        pass


def _find_cte_node(node):
    """Outermost CTE/materialized-CTE node in the tree (DFS from root), or None."""
    if isinstance(node, dict):
        if op_name(node) in _CTE_NODES:
            return node
        for c in node.get("children") or []:
            r = _find_cte_node(c)
            if r is not None:
                return r
    elif isinstance(node, list):
        for x in node:
            r = _find_cte_node(x)
            if r is not None:
                return r
    return None


def extract_query_from_cte_plan(tree):
    """Given the plan of ``WITH base AS (body) q`` (CTE passes disabled), return
    the sub-plan of ``q`` alone: the CTE node's LAST child (children[0] is the
    body definition, children[-1] is the query body that scans it via CTE_SCAN).
    Falls back to the whole tree if no CTE node is present."""
    cte = _find_cte_node(tree)
    if cte is not None:
        kids = [c for c in (cte.get("children") or []) if isinstance(c, dict)]
        if len(kids) >= 2:
            return kids[-1]
    return tree
