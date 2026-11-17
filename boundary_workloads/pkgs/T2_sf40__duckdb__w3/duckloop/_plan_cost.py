"""Physical-plan cost model for the full-data TIME estimate (``tf = ts·Ef/Es``).

The wrap variant runs each query on the up-front sample first and must tell the
caller how long the SAME query would take on the full data before touching it.
Rather than scaling by a product of table-size ratios — which over-estimates
multi-table joins and, worse, is blind to the memory→disk *spill cliff* of a
high-cardinality GROUP BY — this module estimates *relative work*:

    tf = ts · (Ef / Es)

``ts`` is the measured sample time; ``Es`` / ``Ef`` are per-operator plan costs
computed from the SAME physical plan (``EXPLAIN (FORMAT json)``) evaluated with
sample vs. full cardinalities. The ratio is dimensionless, so machine constants
cancel — only the *relative* amount of work has to be right.

Key ingredients / calibrations (empirically validated on fd_hard sf100):

* Per-operator cardinality comes from ``extra_info["Estimated Cardinality"]``
  (the top-level ``cardinality`` field is always ``None`` in DuckDB 1.3.x).
* Spill weight ``w = 10``: once an operator's working set exceeds the memory
  budget, cost is amplified by ``1 + 2·w·passes`` to model spill thrash.
* Budget = ``memory_limit / threads`` (per-thread share, not the global limit —
  hash aggregates OOM/spill well below the global limit under thread pressure).
* Hash-aggregate group count ``G = min(∏ NDV(group cols), input_rows)`` taken
  from the sidecar's per-column NDV — DuckDB's group-by EC defaults to the input
  row count on a stats-less base db and cannot see the true group count.

Everything here is best-effort: any failure returns ``None`` so the caller can
fall back to the product-of-ratios ``_scale_factor`` model.
"""
from __future__ import annotations

import json
import math
import re
from pathlib import Path

W = 10  # spill amplification weight (empirically calibrated)
# Flat penalty on the materialization *write* cost when the body's full output
# spills to disk but the sample fits in memory — the memory-write → disk-thrash
# regime shift. Set deliberately heavy (≥ the ~55× slowdown observed on fd_hard
# sf100, where a wide 288M-row temp table far outran pure row-count scaling) so
# the estimate strongly discourages spilling materializations.
_MAT_DISK_PENALTY = 100
# Max survivors to cost with EXPLAIN in a loop estimate. Real sweeps trim to
# fewer than this, so it is effectively exhaustive; only a pathologically large
# survivor set is capped — the top ``_MAX_EXPLAIN`` (by the loop's own ranking)
# are costed and their mean full/sample scale is applied to all survivors.
_MAX_EXPLAIN = 100

# ── spill-footprint refinement constants (see plan_cost_spill_refinement.md) ──
# These sharpen the per-operator working-set estimate ``ws`` (the value compared
# to ``budget``). They do NOT change the base cost ``e``; below the spill cliff
# the returned cost is byte-identical to the pre-refinement model. Every term is
# additive over the old ``ws`` and each per-row width is floored at the old flat
# constant, so the refined ``ws`` is always strictly greater than the old ``ws``.
_HT_ENTRY = 8           # ht_entry_t bytes (aggregate + join pointer array)
_AGG_LOAD_FACTOR = 1.5  # aggregate_hashtable LOAD_FACTOR
_JOIN_LOAD_FACTOR = 2.0  # join DEFAULT_LOAD_FACTOR
_HASH_BYTES = 8         # stored per-row hash
_NEXT_PTR = 8           # join build-row next pointer
_SORT_OVERHEAD = 8      # per-row sort/run bookkeeping (validity + framing)
_JOIN_FLAT = 16         # old join per-row width (kept as a floor)
_SORT_FLAT = 16         # old sort per-row width (kept as a floor)


def _next_pow2(n):
    n = max(int(n), 1)
    return 1 << (n - 1).bit_length()


def _flag_width(ncols):
    return (max(int(ncols), 1) + 7) // 8  # ceil(ncols/8), at least 1


def _agg_fn_name(agg_text):
    m = re.match(r"\s*([A-Za-z_][A-Za-z0-9_]*)\s*\(", agg_text or "")
    return m.group(1).lower() if m else ""


def _agg_is_distinct(agg_text):
    return "distinct" in (agg_text or "").lower()


def _agg_state_bytes(agg_text):
    """Fixed per-group state bytes for one aggregate. Exact-DISTINCT aggregates
    return 0 here — their per-group cost is the separate ``per_group_distinct``
    term already in ``plan_cost``, so counting it here would double-count."""
    if _agg_is_distinct(agg_text):
        return 0
    fn = _agg_fn_name(agg_text)
    if fn in ("count", "count_star"):
        return 8
    if fn in ("sum", "sumkahan"):
        return 16  # integer sum -> hugeint (approx)
    if fn == "avg":
        return 16  # (count, sum) pair
    if fn in ("stddev", "stddev_samp", "stddev_pop",
              "var_samp", "var_pop", "variance"):
        return 24
    if fn in ("min", "max", "first", "last", "arg_min", "arg_max"):
        return 8
    if fn in ("string_agg", "listagg", "list", "array_agg"):
        return 8  # pointer; heap ignored
    if fn == "approx_count_distinct":
        return 12288  # ~12 KB HLL sketch
    return 8


def _aggregates_of(node):
    ei = node.get("extra_info")
    aggs = ei.get("Aggregates") if isinstance(ei, dict) else None
    if isinstance(aggs, str):
        aggs = [aggs]
    return aggs or []


def _keys_from_extra(node, field, width_map):
    """(#keys, summed base-column width) for the columns named in
    ``extra_info[field]`` (e.g. join ``Conditions`` or sort ``Order By``) that
    resolve to a base column in ``width_map``. Best-effort; ``(0, 0)`` on miss."""
    ei = node.get("extra_info")
    if not isinstance(ei, dict):
        return 0, 0
    text = ei.get(field)
    if isinstance(text, list):
        text = " ".join(str(t) for t in text)
    if not text:
        return 0, 0
    seen, total = set(), 0
    for name in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", str(text)):
        if name in width_map and name not in seen:
            seen.add(name)
            total += width_map[name]
    return len(seen), total


# ── sidecar (row counts + per-column NDV + width) ────────────────────────────

def load_sizes(sample_db_path):
    """Read the ``<sample_db>.sizes.json`` sidecar, or ``None`` if absent."""
    if not sample_db_path:
        return None
    p = Path(str(sample_db_path) + ".sizes.json")
    if not p.is_file():
        return None
    try:
        return json.loads(p.read_text())
    except Exception:
        return None


def _flatten(by_table):
    """``{table: {col: v}}`` -> ``{col: v}`` (column names are ~unique across the
    TPC-DS schema; last-writer-wins is acceptable for a cost heuristic)."""
    out = {}
    for cols in (by_table or {}).values():
        if isinstance(cols, dict):
            out.update(cols)
    return out


# ── budget = memory_limit / threads ──────────────────────────────────────────

def _parse_bytes(s):
    if s is None:
        return None
    s = str(s).strip()
    m = re.match(r"([\d.]+)\s*([KMGT]?)i?B?", s, re.I)
    if not m:
        try:
            return float(s)
        except Exception:
            return None
    val = float(m.group(1))
    unit = m.group(2).upper()
    return val * {"": 1, "K": 1024, "M": 1024 ** 2, "G": 1024 ** 3, "T": 1024 ** 4}[unit]


def effective_budget(conn):
    """Per-thread memory budget in bytes: ``memory_limit / threads`` from the
    connection's current settings. Falls back to 4 GiB / 1 thread."""
    def setting(name):
        try:
            return conn.execute(f"SELECT current_setting('{name}')").fetchone()[0]
        except Exception:
            return None
    mem = _parse_bytes(setting("memory_limit")) or (4 * 1024 ** 3)
    try:
        threads = int(setting("threads") or 1)
    except Exception:
        threads = 1
    return mem / max(threads, 1)


# ── EXPLAIN plan tree ────────────────────────────────────────────────────────

def explain_tree(conn, sql):
    """Physical plan of ``sql`` as parsed JSON (root operator node)."""
    try:
        conn.execute("PRAGMA explain_output='physical_only'")
    except Exception:
        pass
    js = conn.execute("EXPLAIN (FORMAT json) " + sql).fetchall()[0][1]
    tree = json.loads(js)
    # DuckDB wraps the plan in a single-element list; unwrap to the root dict.
    while isinstance(tree, list) and tree:
        tree = tree[0]
    return tree


def _card(node):
    """Per-operator estimated cardinality from ``extra_info`` (the top-level
    ``cardinality`` key is always ``None`` in DuckDB 1.3.x)."""
    ei = node.get("extra_info")
    if isinstance(ei, dict):
        v = ei.get("Estimated Cardinality")
        try:
            return int(v)
        except Exception:
            return None
    return None


# ── group / distinct columns from the parser AST ─────────────────────────────

def _ast(conn, sql):
    return json.loads(conn.execute("SELECT json_serialize_sql(?)", [sql]).fetchone()[0])


def _colrefs(node, out):
    if isinstance(node, dict):
        if node.get("type") == "COLUMN_REF":
            names = node.get("column_names") or []
            if names:
                out.append(names[-1])  # drop table qualifier; keep column name
        for v in node.values():
            _colrefs(v, out)
    elif isinstance(node, list):
        for v in node:
            _colrefs(v, out)


def group_columns(conn, sql):
    """Best-effort list of base column names appearing in any GROUP BY of
    ``sql`` (parser-level; empty list on failure)."""
    try:
        ast = _ast(conn, sql)
    except Exception:
        return []
    cols = []

    def walk(node):
        if isinstance(node, dict):
            if node.get("type") == "SELECT_NODE":
                for ge in (node.get("group_expressions") or []):
                    _colrefs(ge, cols)
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    walk(ast)
    return cols


def distinct_agg_column(conn, sql):
    """Column inside a ``COUNT(DISTINCT x)`` (or similar distinct aggregate), or
    ``None``. Used to size the per-group distinct-hash state. Best-effort."""
    try:
        ast = _ast(conn, sql)
    except Exception:
        return None
    found = [None]

    def walk(node):
        if isinstance(node, dict):
            if node.get("type") == "FUNCTION" and node.get("distinct"):
                cols = []
                _colrefs(node.get("children") or [], cols)
                if cols:
                    found[0] = cols[-1]
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    walk(ast)
    return found[0]


# ── per-operator cost & plan cost ────────────────────────────────────────────

_STREAMING = {"SEQ_SCAN", "PROJECTION", "FILTER", "TABLE_SCAN", "COLUMN_DATA_SCAN",
              "STREAMING_LIMIT", "LIMIT", "TOP_N", "UNGROUPED_AGGREGATE",
              "PERFECT_HASH_GROUP_BY", "STREAMING_WINDOW"}
_AGG = {"HASH_GROUP_BY", "DISTINCT"}
_JOIN = {"HASH_JOIN", "PIECEWISE_MERGE_JOIN", "BLOCKWISE_NL_JOIN",
         "NESTED_LOOP_JOIN", "CROSS_PRODUCT", "IE_JOIN"}
_SORT = {"ORDER_BY", "WINDOW"}


def plan_cost(root, group_cols, ndv_map, width_map, dcol, dcol_ndv, budget, w=W):
    """Sum per-operator work for ``root`` (an ``explain_tree`` result).

    ``ndv_map`` / ``width_map`` are flattened ``{col: value}`` maps for the side
    (sample or full) being costed; ``group_cols`` / ``dcol`` / ``dcol_ndv`` size
    the hash-aggregate group count and distinct state. Returns ``(cost,
    spill_ops)`` — a positive float plus the set of operator classes
    (``{'agg', 'join', 'sort'}``) whose working set exceeded ``budget`` (would
    spill). Raises on a malformed tree (the caller treats that as "cannot
    estimate")."""
    prod_ndv = 1
    for c in group_cols:
        prod_ndv *= max(ndv_map.get(c, 1), 1)
    key_width = sum(width_map.get(c, 8) for c in group_cols) if group_cols else 8
    dwidth = width_map.get(dcol, 8) if dcol else 0
    total = [0.0]
    # Operator classes whose in-memory working set exceeds ``budget`` (i.e. that
    # DuckDB would spill to disk). Reported alongside the cost so callers can warn
    # about a "possible disk spill" and attribute it to the right phase.
    spill_ops = set()

    def child_cards(node):
        return [
            _card(c)
            for c in (node.get("children") or [])
            if isinstance(c, dict) and _card(c) is not None
        ]

    def visit(node):
        if isinstance(node, list):
            for x in node:
                visit(x)
            return
        if not isinstance(node, dict):
            return
        name = (node.get("name") or "").strip().upper()
        if name:
            ch = child_cards(node)
            ec = _card(node)
            inp = sum(ch) if ch else (ec or 0)
            eff = ec if ec is not None else (max(ch) if ch else 0)
            if name in _AGG:
                # group count from NDV, not DuckDB's input-row EC.
                g = min(prod_ndv, inp) if group_cols else eff
                g = max(int(g), 1)
                # per-group distinct-hash state (rows of the distinct column that
                # land in one group), bounded by that column's global NDV.
                per_group_distinct = min(dcol_ndv, max(inp / g, 1)) if (dcol and dcol_ndv) else 0
                # Refined working set: old per-group width + validity bitmap +
                # fixed aggregate state + stored hash, plus the pointer array.
                # Every added term is >= 0 (the array > 0), so ws is strictly
                # greater than the old ``g * (key_width + pgd*dwidth)``.
                try:
                    aggs = _aggregates_of(node)
                    flag = _flag_width(len(group_cols) + len(aggs))
                    state = sum(_agg_state_bytes(a) for a in aggs)
                except Exception:
                    flag, state = 1, 0
                group_row_width = (key_width + per_group_distinct * dwidth
                                   + flag + state + _HASH_BYTES)
                data = g * group_row_width
                table = _next_pow2(g * _AGG_LOAD_FACTOR) * _HT_ENTRY
                ws = data + table
                if ws <= budget:
                    e = inp
                else:
                    passes = math.ceil(ws / budget)
                    e = inp * (1 + 2 * w * passes)
                    spill_ops.add("agg")
            elif name in _JOIN:
                if ch:
                    build, probe = min(ch), max(ch)
                    # Refined build-row width: base-column key width + validity +
                    # stored hash + next pointer, floored at the old flat 16 so it
                    # never drops below the old baseline; plus the pointer table.
                    try:
                        nkeys, kw = _keys_from_extra(node, "Conditions", width_map)
                        row_bytes = _flag_width(nkeys) + kw + _HASH_BYTES + _NEXT_PTR
                    except Exception:
                        row_bytes = 0
                    row_bytes = max(row_bytes, _JOIN_FLAT)
                    data = build * row_bytes
                    table = _next_pow2(build * _JOIN_LOAD_FACTOR) * _HT_ENTRY
                    ws = data + table  # strictly > old build*16 (table > 0)
                    if ws <= budget:
                        e = build + probe
                    else:
                        passes = math.ceil(ws / budget)
                        e = (build + probe) * (1 + 2 * w * passes)
                        spill_ops.add("join")
                else:
                    e = eff
            elif name in _SORT:
                e = inp * max(math.log2(max(inp, 2)), 1.0)
                # Refined sort row width: base-column sort-key width + validity,
                # floored at the old flat 16, plus a small per-row run overhead so
                # ws is strictly greater than the old ``inp * 16``.
                try:
                    nkeys, kw = _keys_from_extra(node, "Order By", width_map)
                    row_bytes = _flag_width(nkeys) + kw
                except Exception:
                    row_bytes = 0
                row_bytes = max(row_bytes, _SORT_FLAT) + _SORT_OVERHEAD
                ws = inp * row_bytes
                if ws > budget:
                    runs = math.ceil(ws / budget)
                    e += inp * 2 * max(math.ceil(math.log2(max(runs, 2))), 1) * w
                    spill_ops.add("sort")
            else:
                e = inp  # streaming / unknown operators
            total[0] += e
        for v in node.values():
            visit(v)

    visit(root)
    return total[0], spill_ops


def _root_card(tree):
    """Output cardinality of the plan's root operator (rows the query produces),
    descending to the first annotated node. ``None`` if none is annotated."""
    def find(n):
        if isinstance(n, dict):
            c = _card(n)
            if c is not None:
                return c
            for ch in (n.get("children") or []):
                r = find(ch)
                if r is not None:
                    return r
        elif isinstance(n, list):
            for x in n:
                r = find(x)
                if r is not None:
                    return r
        return None
    return find(tree)


def _projected_row_width(conn, sql, width_map):
    """Approximate bytes per output row of ``sql``: sum of the widths of the
    distinct columns it references. Used only for the spill threshold, so a rough
    over-count (join keys included) is fine. Floors at a small positive value."""
    cols = []
    try:
        _colrefs(_ast(conn, sql), cols)
    except Exception:
        pass
    seen, total = set(), 0
    for c in cols:
        if c not in seen:
            seen.add(c)
            total += width_map.get(c, 8)
    return max(total, 8)


# ── estimate entry points ────────────────────────────────────────────────────

def estimate_exec_time(sample_conn, full_conn, sql, ts, sizes, budget):
    """Full-data time for a standalone query: ``(tf, spilled)`` where ``tf =
    ts · Ef/Es`` and ``spilled`` is True if the FULL-data plan would spill any
    operator to disk. ``(None, False)`` on any failure (missing NDV, degenerate
    cost, EXPLAIN error)."""
    if sizes is None or not sizes.get("full_ndv"):
        return None, False
    try:
        gcols = group_columns(sample_conn, sql)
        dcol = distinct_agg_column(sample_conn, sql)
        ndv_s = _flatten(sizes.get("sample_ndv"))
        ndv_f = _flatten(sizes.get("full_ndv"))
        width = _flatten(sizes.get("width"))
        es, _ = plan_cost(explain_tree(sample_conn, sql), gcols, ndv_s, width,
                          dcol, ndv_s.get(dcol, 0) if dcol else 0, budget)
        ef, ef_ops = plan_cost(explain_tree(full_conn, sql), gcols, ndv_f, width,
                               dcol, ndv_f.get(dcol, 0) if dcol else 0, budget)
    except Exception:
        return None, False
    if not (es > 0 and ef > 0 and math.isfinite(es) and math.isfinite(ef)):
        return None, False
    tf = ts * ef / es
    if not (math.isfinite(tf) and tf >= 0):
        return None, False
    return tf, bool(ef_ops)


def estimate_loop_time(sample_conn, full_conn, parts, survivor_idx, per_q,
                       cte_name, cte_body, mat_dur, sizes, budget):
    """Two-phase loop estimate → ``(total, materialize, query, mat_spill,
    query_spill)`` — three time components (seconds) plus two booleans flagging
    whether the materialization write/join and the per-query aggregation are
    estimated to spill to disk on the target tier.

    Phase 1 (materialize): scale the measured sample materialization time by the
    larger of two full/sample ratios — the join *compute* cost (plan_cost over
    input cardinalities) and the *write* cost of persisting the body's output to
    the temp table (``out_rows`` × row width, penalized by ``_MAT_DISK_PENALTY``
    when the full output spills to disk but the sample fits in memory). A wide
    multi-join written to a temp table is write-bound, which the compute cost
    alone badly under-estimates.

    Phase 2 (query): cost each survivor's full/sample scale and apply the mean
    scale to the survivors' total sample query time:

        est_query = mean(Ef_i/Es_i over the costed survivors) · Σ per_q[i]

    To bound EXPLAIN overhead, at most ``_MAX_EXPLAIN`` (=100) survivors are
    costed — the top ones by the loop's ranking (``survivor_idx`` arrives
    rank-ordered); real sweeps trim below that, so it is effectively exhaustive.
    Each costed survivor is EXPLAINed on the sample (where ``base`` is
    materialized) and via the *inlined* query on the full db, subtracting the
    materialization cost to isolate query-phase work. ``(None, None, None,
    False, False)`` on failure."""
    if sizes is None or not sizes.get("full_ndv"):
        return None, None, None, False, False
    try:
        ndv_s = _flatten(sizes.get("sample_ndv"))
        ndv_f = _flatten(sizes.get("full_ndv"))
        width = _flatten(sizes.get("width"))

        # Phase 1 — materialization (CTE body: scans + joins, no group-by).
        tree_s = explain_tree(sample_conn, cte_body)
        tree_f = explain_tree(full_conn, cte_body)
        es_mat, _ = plan_cost(tree_s, [], ndv_s, width, None, 0, budget)
        ef_mat, ef_mat_ops = plan_cost(tree_f, [], ndv_f, width, None, 0, budget)
        if not (es_mat > 0 and ef_mat > 0):
            return None, None, None, False, False
        compute_ratio = ef_mat / es_mat
        # The materialization spills if the CTE body's joins overflow on the full
        # side, or (below) if its output is too wide to write in memory (pen_f).
        mat_spill = "join" in ef_mat_ops
        # Write term: materializing out_rows × row_width bytes to the temp table.
        # Dominant (and super-linear) for a wide body whose full output spills to
        # disk while the sample fits in memory — priced via the output-row ratio
        # with a flat disk penalty on the spilling side. Combined via max() so a
        # compute-bound / aggregating body still uses the compute ratio.
        ratio = compute_ratio
        es_out, ef_out = _root_card(tree_s), _root_card(tree_f)
        # Prefer the EXACT materialized sample size (base is already a temp table
        # on sample_conn) over DuckDB's EXPLAIN estimate, which inflates a
        # multi-LEFT-JOIN's sample output (~9× here) and would shrink the ratio.
        try:
            actual = sample_conn.execute(
                f'SELECT count(*) FROM "{cte_name}"').fetchone()[0]
            if actual and actual > 0:
                es_out = actual
        except Exception:
            pass
        if es_out and ef_out and es_out > 0:
            row_width = _projected_row_width(sample_conn, cte_body, width)
            pen_f = _MAT_DISK_PENALTY if ef_out * row_width > budget else 1.0
            pen_s = _MAT_DISK_PENALTY if es_out * row_width > budget else 1.0
            write_ratio = (ef_out / es_out) * (pen_f / pen_s)
            ratio = max(compute_ratio, write_ratio)
            mat_spill = mat_spill or (pen_f > 1.0)
        est_mat = (mat_dur or 0.0) * ratio

        # Phase 2 — average full/sample scale over the (top-capped) survivors.
        survivors = list(survivor_idx)
        if not survivors:
            return est_mat, est_mat, 0.0, mat_spill, False
        costed = survivors[:_MAX_EXPLAIN]  # rank-ordered; cap the EXPLAIN work
        scales = []
        query_spill = False
        for i in costed:
            part = parts[i]
            gcols = group_columns(sample_conn, part)
            dcol = distinct_agg_column(sample_conn, part)
            es_q, _ = plan_cost(explain_tree(sample_conn, part), gcols, ndv_s, width,
                                dcol, ndv_s.get(dcol, 0) if dcol else 0, budget)
            inlined = f"WITH {cte_name} AS ({cte_body}) {part}"
            ef_full, ef_full_ops = plan_cost(explain_tree(full_conn, inlined),
                                             gcols, ndv_f, width,
                                             dcol, ndv_f.get(dcol, 0) if dcol else 0, budget)
            # Query-phase spill = the aggregate / sort overflowing; the join spill
            # (if any) belongs to the CTE body and is already in ``mat_spill``.
            if ef_full_ops & {"agg", "sort"}:
                query_spill = True
            ef_q = max(ef_full - ef_mat, 1.0)  # isolate query-phase work
            if es_q > 0:
                scales.append(ef_q / es_q)
        if not scales:
            return None, None, None, False, False
        avg_scale = sum(scales) / len(scales)
        sample_query_time = sum(per_q.get(i, 0.0) for i in survivors)
        est_query = avg_scale * sample_query_time
    except Exception:
        return None, None, None, False, False
    total = est_mat + est_query
    if not math.isfinite(total):
        return None, None, None, False, False
    return total, est_mat, est_query, mat_spill, query_spill
