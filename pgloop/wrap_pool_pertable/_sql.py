"""SQL text handling for pgloop.

The PREFIX (a ``WITH ...`` clause; materialized up front, never bound to SQL
parameters) is parsed with pglast -- libpg_query, PostgreSQL's own parser --
replacing DuckDB's ``json_serialize_sql``. Loop PARTS may carry psycopg
``%(name)s`` placeholders, which no SQL parser accepts, so parts are only ever
spliced as text (exactly as duckloop does), never parsed.

The con.loop sub-sample is ``ORDER BY random() LIMIT n`` (PostgreSQL has no
``USING SAMPLE reservoir`` for subqueries): an exact uniform n-row draw.
"""
from __future__ import annotations

import re

from pglast import ast, parse_sql
from pglast.stream import RawStream

# Synthetic column tagging each result row with the index of the query that
# produced it (shared with ``_ui._QIDX``).
from ._ui import _QIDX


def qident(name):
    """Double-quote an identifier (embedded quotes doubled)."""
    return '"' + str(name).replace('"', '""') + '"'


def _walk(node):
    """Every pglast node under ``node`` (inclusive), depth-first."""
    if isinstance(node, ast.Node):
        yield node
        for attr in node:
            yield from _walk(getattr(node, attr))
    elif isinstance(node, (list, tuple)):
        for item in node:
            yield from _walk(item)


def is_session_setting(sql):
    """True if ``sql`` parses to statements that are all ``SET`` / ``RESET`` /
    ``SHOW`` (session settings, e.g. ``SET work_mem = '1GB'``). False for
    anything else, or for text that does not parse (e.g. ``%(name)s``)."""
    try:
        stmts = parse_sql(sql)
    except Exception:
        return False
    return bool(stmts) and all(
        isinstance(s.stmt, (ast.VariableSetStmt, ast.VariableShowStmt)) for s in stmts)


# ── prefix CTEs ──────────────────────────────────────────────────────────────
def parse_ctes(prefix):
    """``[(name, body_sql, aliases, self_ref), ...]`` for every CTE of a
    ``WITH`` prefix, in declaration order, or ``None`` if ``prefix`` is not a
    WITH-CTE (or does not parse). ``body_sql`` is the CTE's query deparsed by
    PostgreSQL's grammar; ``aliases`` its column-alias list; ``self_ref`` True
    for a recursive CTE whose body references its own name (it must then be
    materialized under ``WITH RECURSIVE``)."""
    text = (prefix or "").strip()
    if not text:
        return None
    try:
        stmts = parse_sql(text.rstrip().rstrip(";") + "\nSELECT 1")
    except Exception:
        return None
    if len(stmts) != 1:
        return None
    stmt = stmts[0].stmt
    wc = getattr(stmt, "withClause", None)
    if not isinstance(stmt, ast.SelectStmt) or wc is None or not wc.ctes:
        return None
    out = []
    for cte in wc.ctes:
        name = cte.ctename
        aliases = [s.sval for s in (cte.aliascolnames or ())]
        self_ref = bool(wc.recursive) and any(
            isinstance(n, ast.RangeVar) and n.schemaname is None
            and n.relname == name
            for n in _walk(cte.ctequery))
        out.append((name, RawStream()(cte.ctequery), aliases, self_ref))
    return out


def _aliased(body, aliases):
    """``body`` with its column aliases applied (as duckloop's materializer)."""
    if not aliases:
        return body
    cols = "(" + ", ".join(qident(a) for a in aliases) + ")"
    return f"SELECT * FROM ({body}) AS _dl{cols}"


def cte_select(name, body, aliases, self_ref):
    """A standalone SELECT computing one CTE (earlier CTEs must already be
    resolvable by name, e.g. as scratch tables): a recursive body is wrapped in
    ``WITH RECURSIVE name(cols) AS (body) SELECT * FROM name``."""
    if self_ref:
        cols = ("(" + ", ".join(qident(a) for a in aliases) + ")") if aliases else ""
        return (f"WITH RECURSIVE {qident(name)}{cols} AS ({body}) "
                f"SELECT * FROM {qident(name)}")
    return _aliased(body, aliases)


def _decl(name, body, aliases, materialized=False):
    cols = ("(" + ", ".join(qident(a) for a in aliases) + ")") if aliases else ""
    mat = " MATERIALIZED" if materialized else ""
    return f"{qident(name)}{cols} AS{mat} ({body})"


def terminal_body(prefix):
    """``(name, body)`` for the TERMINAL CTE made SELF-CONTAINED: the earlier
    CTEs are attached as a leading ``WITH RECURSIVE`` (so the body plans on a
    connection where they do not exist as tables) and its column aliases are
    applied. ``None`` for a non-CTE prefix. (duckloop ``_terminal_body``.)"""
    ctes = parse_ctes(prefix)
    if not ctes:
        return None
    name, body, aliases, self_ref = ctes[-1]
    if self_ref:
        body = cte_select(name, body, aliases, True)
    else:
        body = _aliased(body, aliases)
    if len(ctes) > 1:
        decls = [_decl(n, b, a) for n, b, a, _s in ctes[:-1]]
        body = "WITH RECURSIVE " + ",\n".join(decls) + "\n" + body
    return name, body


def subsampled(body, n_rows):
    """The terminal body as the LOOP reads it: an exact uniform draw of
    ``n_rows`` rows (all rows if fewer). ``None`` -> unsampled."""
    if n_rows is None:
        return body
    return f"SELECT * FROM ({body}) AS _dls ORDER BY random() LIMIT {int(n_rows)}"


# ── inlining a prefix into one statement (duckloop _stddev, text splicing) ───
_WITH_HEAD_RE = r"(?is)^\s*with\s+recursive\b\s*|^\s*with\b\s*"


def splice_ctes(decls, part):
    """One statement = ``decls`` (``name AS (...)`` strings) + ``part`` under a
    single ``WITH RECURSIVE``; a ``part`` with its OWN ``WITH`` has its CTEs
    spliced in after ``decls`` (two chained WITH clauses are a syntax error)."""
    head = "WITH RECURSIVE " + ",\n".join(decls)
    m = re.match(_WITH_HEAD_RE, part)
    if m:
        return head + ",\n" + part[m.end():]
    return head + "\n" + part


def inline_prefix(prefix, part):
    """Self-contained query = the prefix's ``WITH`` clause + ``part`` (merged into
    one WITH if ``part`` has its own). Empty / bare-table prefix -> ``part``."""
    text = (prefix or "").strip()
    if not text:
        return part
    if re.match(r"(?is)^\s*with\b", text):
        pfx = text.rstrip().rstrip(";")
        m = re.match(_WITH_HEAD_RE, part)
        if m:
            return pfx + ",\n" + part[m.end():]
        return pfx + "\n" + part
    return part


def inline_prefix_subsample(prefix, part, n_rows, *, materialize_terminal=True):
    """Self-contained query = the prefix inlined with the TERMINAL CTE ``T``
    replaced by ``__dl_T_full`` (its original body) plus
    ``T AS MATERIALIZED (SELECT * FROM __dl_T_full ORDER BY random() LIMIT n)``.
    ``MATERIALIZED`` makes every reference to ``T`` (e.g. a self-join) see ONE
    draw. ``n_rows=None`` keeps the terminal unsampled (still MATERIALIZED, so
    it is costed / evaluated once like the pooled path's table). Falls back to a
    plain inline when ``prefix`` is not a WITH-CTE."""
    text = (prefix or "").strip()
    if not text:
        return part
    ctes = parse_ctes(prefix)
    if not ctes:
        return inline_prefix(prefix, part)
    decls = [_decl(n, b, a) for n, b, a, _s in ctes[:-1]]
    t_name, t_body, t_aliases, _self = ctes[-1]
    internal = f"__dl_{t_name}_full"
    decls.append(_decl(internal, t_body, t_aliases))
    decls.append(_decl(t_name, subsampled(f"SELECT * FROM {qident(internal)}", n_rows),
                       [], materialized=materialize_terminal))
    return splice_ctes(decls, part)


# ── loop parts ───────────────────────────────────────────────────────────────
def wrap(idx, part):
    """Tag a query's rows with its index so pooled results stay attributable."""
    body = part.rstrip().rstrip(";")
    return f"SELECT {int(idx)} AS {_QIDX}, _dl.* FROM (\n{body}\n) AS _dl"


def is_ordered(sql):
    """Heuristic (as duckloop): does the query impose a row order? Used only to
    label a multi-row stddev range as positional vs ordered."""
    try:
        return bool(re.search(r"\border\s+by\b", sql or "", re.I))
    except Exception:
        return False


# ── table groups for the product-of-ratios fallback estimate ─────────────────
def table_groups(sql):
    """One group per SELECT scope: the base-table names JOINED TOGETHER in that
    scope's FROM list (comma joins and JOIN trees alike). Subqueries / CTE
    bodies are their own scopes. Port of duckloop ``_ast_table_groups`` to
    PostgreSQL's parse tree. ``sql`` must be parameter-free (mogrified)."""
    stmts = parse_sql(sql)
    groups = []

    def collect(item, acc):
        if isinstance(item, ast.RangeVar):
            if item.relname:
                acc.append(item.relname)
        elif isinstance(item, ast.JoinExpr):
            collect(item.larg, acc)
            collect(item.rarg, acc)
        # RangeSubselect / RangeFunction: separate scope, reached by the walk.

    for st in stmts:
        for node in _walk(st.stmt):
            if isinstance(node, ast.SelectStmt) and node.fromClause:
                acc = []
                for item in node.fromClause:
                    collect(item, acc)
                if acc:
                    groups.append(acc)
    return groups
