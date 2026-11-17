"""Sample-database runner with materialization, batching, trimming — and
interactive sample→full escalation.

This variant combines all four levers, and pauses to ask the caller before it
spends time on more work:

* **materialization** — the ``prefix`` is materialized as a TEMP table
  (``_materialize``) on whichever connection is running;
* **parallelism** — rendered queries are executed in ``UNION ALL`` batches
  (``_chunker`` groups them);
* **sampling** — the connection handed in is ALREADY backed by a *stratified
  sample database* built up front by the harness (see ``__init__.connect``),
  so the sweep runs entirely over the sample, never over the full data;
* **trimming** — with ``top_k`` and/or ``top_p`` the sweep keeps only the
  best-ranking queries and re-runs *those* over the full data.

Interactive flow of one ``con.loop(...)`` call
----------------------------------------------

1. **Materialize + run the first batch on the sample.** The passed ``conn`` is
   the sample connection itself. Materialize the prefix, then run only the
   first batch, printing the usual progress row.

2. **Interaction #1 (only if more batches remain).** Show the first batch's
   results (order_by applied, no trimming) and the estimated time to finish the
   remaining queries on the sample (the real per-query ETA), then ask via a
   blocking ``input()`` whether to continue. On *no*, return the first batch's
   rows. On *yes*, run the remaining batches.

3. **Interaction #2 (after the sample pass).** ALWAYS show every sample query's
   results (order_by applied, NEVER trimmed) and a (placeholder) estimate of
   the full-data time, then ask whether to run on the full data. On *no*,
   return those untrimmed sample results.

4. **Full-data pass (on yes).** Open a *separate* read-only connection to the
   ORIGINAL database, re-run the selected queries there — the trimmed survivors
   if ``top_k`` / ``top_p`` were given, else ALL queries — apply the same
   trimming selection to the full-data results (when trimming), and return them.

``con.execute`` (single query) follows the same idea via ``run_exec``: run on
the sample, show the result + timing + a (placeholder) full estimate, ask, and
either return the sample rows or re-run on the full data.

Trimming knobs
--------------

* ``order_by`` — list of ``(column, "asc"|"desc")`` pairs over the queries'
  shared one-row output schema (a bare ``"column"`` string means ascending).
  Required whenever ``top_k`` or ``top_p`` is given. Given on its own (no
  ``top_k`` / ``top_p``), it does not trim — every query's rows are returned,
  globally sorted by it. It also orders the rows returned by the
  short-circuit / unsupported-trim paths (``m == 0``, multi-row).
* ``top_k`` — a *ratio* in ``[0, 1)``. Keep the top ``m = int(k * R)``
  rows of the ranked ``R`` results, but by whole tied-value groups: walk the
  ranked groups and include a group while the running count stays ``<= m``;
  the top group is always included in full even if it alone exceeds ``m``
  (so a run of duplicates at the very top is never split), while a
  lower group that would overflow ``m`` is dropped entirely (top 2 of
  ``10, 9, 9, 9`` keeps only ``10``). ``m == 0`` short-circuits to
  "return all sample rows".
* ``top_p`` — list of ``(column, threshold)`` pairs; every column must also
  appear in ``order_by``. Scanning columns in ``order_by`` order, narrow the
  rows to those ``<= threshold`` (column is ``asc``) or ``>= threshold``
  (column is ``desc``).
* ``top_k`` **and** ``top_p`` together — keep the **intersection** of the two
  selected row sets.

``run_passes`` returns a single ``pandas.DataFrame`` (the per-query timings
are printed live in the progress table, not returned).
"""
from __future__ import annotations

import contextlib
import json
import math
import os
import re
import threading
import time
from collections import namedtuple
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import duckdb
import pandas as _pd

from . import _chunker, _materialize, cost_estimate, _stddev


# Parts within a chunk are fused with this fixed set operator.
_SEPARATOR = "\nUNION ALL\n"

# The suffix inserted before the file extension to name the sample db. Kept in
# sync with the harness-side builder (tasks/_sample_db_common.py).
_SAMPLE_MARKER = ".sample"


def sample_db_path(original_db):
    """Locate the sample database for ``original_db``.

    ``DUCKLOOP_SAMPLE_DB`` (an absolute path) wins when set — the harness uses it
    to place the sample OUTSIDE the agent's working directory. Otherwise fall
    back to the sibling ``<stem>.sample<suffix>`` convention (``db.duckdb`` ->
    ``db.sample.duckdb``); an ``original_db`` already carrying the ``.sample``
    marker is returned unchanged. (Building the sample is the harness's job; the
    loop only needs to locate the file.)"""
    env = os.environ.get("DUCKLOOP_SAMPLE_DB")
    if env:
        return Path(env)
    p = Path(original_db)
    if p.stem.endswith(_SAMPLE_MARKER):
        return p
    return p.with_name(p.stem + _SAMPLE_MARKER + p.suffix)


def large_sample_db_path():
    """The LARGER sample database for the sf>=100 three-tier flow, from
    ``DUCKLOOP_SAMPLE_DB_LARGE``. Returns ``None`` when unset — the wrapper then
    runs the ordinary two-tier (sample -> full) flow."""
    env = os.environ.get("DUCKLOOP_SAMPLE_DB_LARGE")
    return Path(env) if env else None


# Synthetic column tagging each result row with the index of the query that
# produced it, so a batch's ``UNION ALL`` rows stay attributable to queries
# (needed to rank / select). Dropped before the result is returned.
_QIDX = "__dl_qidx__"


# ── DuckDB progress-bar control ──────────────────────────────────────────────
#
# DuckDB prints its own query progress bar whenever stdout is a TTY (ours is, so
# the blocking [Y/N] prompts work) and a statement runs past ~2s. For the short,
# batched queries it is just noise, and its continuous redraw stops the output
# from ever going quiet. We keep it OFF on every connection and switch it on only
# around the two long single statements where a live bar helps: the full-data
# prefix materialization in ``run_passes`` and the full-data query in ``run_exec``.

def _set_progress_bar(conn, enabled):
    """Turn DuckDB's built-in progress bar on/off for ``conn`` (best-effort)."""
    try:
        conn.execute(f"SET enable_progress_bar = {'true' if enabled else 'false'}")
    except Exception:
        pass


@contextlib.contextmanager
def _progress_bar(conn):
    """Enable the progress bar for the duration of the block, then restore OFF."""
    _set_progress_bar(conn, True)
    try:
        yield
    finally:
        _set_progress_bar(conn, False)


# ── duration formatting ─────────────────────────────────────────────────────

def _fmt_dur(seconds):
    """Human-readable duration: ms / s / min / hr."""
    if seconds < 1:
        return f"{seconds * 1000:.1f} ms"
    if seconds < 60:
        return f"{seconds:.2f} s"
    if seconds < 3600:
        return f"{seconds / 60:.2f} min"
    return f"{seconds / 3600:.2f} hr"


# ── interaction: display, estimate (placeholder), and the proceed prompt ─────

def _fmt_est(seconds):
    """Format an estimate component that may be ``None`` (couldn't estimate)."""
    return "n/a" if seconds is None else _fmt_dur(seconds)


# ── full-data time estimation ────────────────────────────────────────────────
#
# We extrapolate the measured sample time to the full data by a per-query *scale
# factor* derived from how aggressively the query's tables were sampled. Model:
#   * sample-vs-full ratio of a table T: r(T) = sample_rows(T) / full_rows(T),
#     taken from ``duckdb_tables().estimated_size`` (scan-free, exact).
#   * the query's tables are grouped by which are JOINED TOGETHER, read straight
#     from the PARSER AST (``json_serialize_sql`` — no binding, no optimizer, so
#     "which tables are joined" is exactly as written). Each SELECT/CTE/set-op
#     scope is a group; tables in one FROM join tree multiply.
#   * a group's ratio is the product of its members' ratios (a join of tables
#     sampled at r1, r2 yields ~r1*r2 of the full join). The query is scaled by
#     ``1 / min(group ratio)`` — the most-blown-up group dominates the cost.
#   * a single table => 1/r(T); no matched tables => factor 1 (no scaling).


def _json_ast(conn, query):
    """Parse ``query`` to its parser-level AST (JSON) via ``json_serialize_sql``.
    Parser-only: no catalog binding (works on rendered queries / temp tables /
    even unknown names) and no optimizer transforms."""
    js = conn.execute("SELECT json_serialize_sql(?)", [query]).fetchone()[0]
    return json.loads(js)


def _ast_table_groups(ast):
    """Return a list of groups (each a list of ``BASE_TABLE`` names) — one group
    per SELECT/CTE/set-op scope, holding the base tables in THAT scope's FROM
    join tree. Nested subquery scopes are separate groups (not descended into
    here; they're reached as their own SELECT_NODEs)."""
    groups = []

    def collect_from(ft, acc):
        if not isinstance(ft, dict):
            return
        t = ft.get("type")
        if t == "BASE_TABLE":
            name = ft.get("table_name")
            if name:
                acc.append(name)
        elif t == "JOIN":  # covers explicit JOIN and comma/CROSS (ref_type CROSS)
            collect_from(ft.get("left"), acc)
            collect_from(ft.get("right"), acc)
        # SUBQUERY / TABLE_FUNCTION / EXPRESSION_LIST: a separate scope — the
        # inner SELECT_NODE (if any) is picked up by the walk below.

    def walk(node):
        if isinstance(node, dict):
            if node.get("type") == "SELECT_NODE":
                acc = []
                collect_from(node.get("from_table"), acc)
                if acc:
                    groups.append(acc)
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for it in node:
                walk(it)

    walk(ast)
    return groups


def _table_sizes(conn):
    """``{table_name: estimated_size}`` for every user table on ``conn`` (base
    tables plus any temp tables), from ``duckdb_tables()`` — no data scan."""
    rows = conn.execute(
        "SELECT table_name, estimated_size FROM duckdb_tables()"
    ).fetchall()
    return {name: (size or 0) for name, size in rows}


def _full_table_sizes(original_path):
    """Table sizes of the FULL database via a brief read-only (metadata-only)
    open — no data is scanned."""
    con = duckdb.connect(str(original_path), read_only=True)
    try:
        return _table_sizes(con)
    finally:
        con.close()


def _table_sizes_for_estimate(conn, original_path):
    """Return ``(sample_sizes, full_sizes)`` for the scale-factor model.

    Prefer the EXACT ``COUNT(*)`` of every table in the sample and the full db,
    cached beside the sample at build time (``<sample_db>.sizes.json``) — those
    are stable and correct. Only if that cache is missing/unreadable fall back to
    DuckDB's rough, unstable ``estimated_size`` (a planner guess), which is what
    produced the wild multi-hour estimates."""
    try:
        sample_db = _database_path(conn)
        if sample_db:
            sidecar = Path(str(sample_db) + ".sizes.json")
            if sidecar.is_file():
                data = json.loads(sidecar.read_text())
                samp = {k: int(v) for k, v in (data.get("sample") or {}).items()}
                full = {k: int(v) for k, v in (data.get("full") or {}).items()}
                if samp and full:
                    return samp, full
    except Exception:
        pass
    return _table_sizes(conn), _full_table_sizes(original_path)


def _scale_factor(conn, query, sample_sizes, full_sizes, extra_ratios=None):
    """Full/sample time scale factor for ``query`` (see model above). Tables not
    present in the catalog (CTE names, aliases, …) are ignored. ``extra_ratios``
    supplies a sample/full ratio for tables not in ``full_sizes`` (e.g. the
    materialized prefix temp table). Returns ``1.0`` when nothing matches."""
    extra_ratios = extra_ratios or {}
    try:
        groups = _ast_table_groups(_json_ast(conn, query))
    except Exception:
        return 1.0

    def ratio(t):
        if t in extra_ratios:
            return extra_ratios[t]
        s, f = sample_sizes.get(t), full_sizes.get(t)
        if s and f:
            return s / f
        return None

    group_ratios = []
    for g in groups:
        r, any_t = 1.0, False
        for t in g:
            rt = ratio(t)
            if rt and rt > 0:
                r *= rt
                any_t = True
        if any_t:
            group_ratios.append(r)
    if not group_ratios:
        return 1.0
    min_ratio = min(group_ratios)
    return (1.0 / min_ratio) if min_ratio > 0 else 1.0


def _estimate_exec(conn, query, sample_elapsed, original_path):
    """Estimated full-data time for a single query, or ``None`` if it can't be
    estimated (in-memory / metadata unavailable).

    Primary model: the spill-aware physical-plan cost ``tf = ts·Ef/Es`` (see
    :mod:`.cost_estimate`). Falls back to the product-of-ratios scale factor if the
    plan-cost path can't run (no NDV sidecar, EXPLAIN failure, degenerate cost)."""
    if not original_path:
        return None
    # Primary: plan-cost model.
    full_conn = None
    try:
        sizes = cost_estimate.load_sizes(_database_path(conn))
        if sizes and sizes.get("full_ndv"):
            budget = cost_estimate.effective_budget(conn)
            full_conn = duckdb.connect(str(original_path), read_only=True)
            tf, _ = cost_estimate.estimate_exec_time(
                conn, full_conn, query, sample_elapsed, sizes, budget
            )
            if tf is not None:
                return tf
    except Exception:
        pass
    finally:
        if full_conn is not None:
            with contextlib.suppress(Exception):
                full_conn.close()
    # Fallback: product-of-ratios scale factor.
    try:
        sample_sizes, full_sizes = _table_sizes_for_estimate(conn, original_path)
    except Exception:
        return None
    return sample_elapsed * _scale_factor(conn, query, sample_sizes, full_sizes)


def _estimate_loop(conn, parts, survivor_idx, per_q_times, prefix, sample_mat_dur,
                   original_path):
    """Estimated full-data ``(total, materialize, query)`` seconds for the loop:
    materialization scaled from the sample-side materialization time, plus the
    sum over surviving instances of ``per-instance sample time × scale factor``
    (each rendered instance estimated like ``con.execute``, with the materialized
    prefix table's ratio injected). Returns ``(None, None, None)`` if it can't be
    estimated."""
    if not original_path:
        return None, None, None
    cte = _materialize.parse_cte_prefix(conn, prefix)

    # Primary: two-phase spill-aware plan-cost model.
    if cte:
        full_conn = None
        try:
            sizes = cost_estimate.load_sizes(_database_path(conn))
            if sizes and sizes.get("full_ndv"):
                budget = cost_estimate.effective_budget(conn)
                full_conn = duckdb.connect(str(original_path), read_only=True)
                total, est_mat, est_query, _, _ = cost_estimate.estimate_loop_time(
                    conn, full_conn, parts, survivor_idx, per_q_times,
                    cte[0], cte[1], sample_mat_dur, sizes, budget,
                )
                if total is not None:
                    return total, est_mat, est_query
        except Exception:
            pass
        finally:
            if full_conn is not None:
                with contextlib.suppress(Exception):
                    full_conn.close()

    # Fallback: product-of-ratios scale factor.
    try:
        sample_sizes, full_sizes = _table_sizes_for_estimate(conn, original_path)
    except Exception:
        return None, None, None

    est_mat = 0.0
    extra_ratios = {}
    if cte:
        name, body = cte
        prefix_factor = _scale_factor(conn, body, sample_sizes, full_sizes)
        est_mat = (sample_mat_dur or 0.0) * prefix_factor
        # sample/full ratio of the materialized prefix table.
        extra_ratios[name] = (1.0 / prefix_factor) if prefix_factor > 0 else 1.0

    est_query = 0.0
    for i in survivor_idx:
        t_i = per_q_times.get(i, 0.0)
        est_query += t_i * _scale_factor(
            conn, parts[i], sample_sizes, full_sizes, extra_ratios
        )
    return est_mat + est_query, est_mat, est_query


# ── tiered estimation / execution helpers (three-tier sf>=100 flow) ───────────

def _sidecar_for(db_path):
    """Load the sizes sidecar (counts + NDV + width) beside a sample/full db."""
    return cost_estimate.load_sizes(db_path) if db_path else None


def _tier_sizes(es_sidecar, ef_sidecar, ef_is_full):
    """Plan-cost ``sizes`` dict for an estimate whose Es side is ``es_sidecar``'s
    SAMPLE tier and whose Ef side is ``ef_sidecar``'s SAMPLE tier
    (``ef_is_full=False``, a larger sample) or its FULL tier
    (``ef_is_full=True``)."""
    if not es_sidecar or not ef_sidecar:
        return None
    return {
        "sample": es_sidecar.get("sample"),
        "sample_ndv": es_sidecar.get("sample_ndv"),
        "full": ef_sidecar.get("full") if ef_is_full else ef_sidecar.get("sample"),
        "full_ndv": (ef_sidecar.get("full_ndv") if ef_is_full
                     else ef_sidecar.get("sample_ndv")),
        "width": es_sidecar.get("width") or ef_sidecar.get("width"),
    }


def _estimate_exec_between(es_conn, ef_conn, query, ts, sizes):
    """Estimated ``(time, spill)`` on the Ef tier for ``query`` measured on Es
    (``ts·Ef/Es``); ``spill`` flags a probable full-tier disk spill. plan-cost
    primary + product-of-ratios fallback (the fallback reports ``spill=False``).
    ``(None, False)`` if neither works."""
    try:
        if sizes and sizes.get("full_ndv"):
            budget = cost_estimate.effective_budget(es_conn)
            tf, spill = cost_estimate.estimate_exec_time(
                es_conn, ef_conn, query, ts, sizes, budget)
            if tf is not None:
                return tf, spill
    except Exception:
        pass
    try:
        s = {k: int(v) for k, v in (sizes.get("sample") or {}).items()}
        f = {k: int(v) for k, v in (sizes.get("full") or {}).items()}
        if s and f:
            return ts * _scale_factor(es_conn, query, s, f), False
    except Exception:
        pass
    return None, False


def _estimate_loop_between(es_conn, ef_conn, parts, survivor_idx, per_q, prefix,
                           mat_dur, sizes):
    """Two-phase loop estimate ``(total, materialize, query, mat_spill,
    query_spill)`` on the Ef tier measured on Es; the two booleans flag a probable
    disk spill in each phase. plan-cost primary + product-of-ratios fallback (the
    fallback reports both spill flags ``False``)."""
    cte = _materialize.parse_cte_prefix(es_conn, prefix)
    if cte and sizes and sizes.get("full_ndv"):
        try:
            budget = cost_estimate.effective_budget(es_conn)
            total, est_mat, est_query, mat_spill, query_spill = \
                cost_estimate.estimate_loop_time(
                    es_conn, ef_conn, parts, survivor_idx, per_q,
                    cte[0], cte[1], mat_dur, sizes, budget,
                )
            if total is not None:
                return total, est_mat, est_query, mat_spill, query_spill
        except Exception:
            pass
    try:
        s = {k: int(v) for k, v in (sizes.get("sample") or {}).items()}
        f = {k: int(v) for k, v in (sizes.get("full") or {}).items()}
    except Exception:
        return None, None, None, False, False
    est_mat = 0.0
    extra_ratios = {}
    if cte:
        name, body = cte
        pf = _scale_factor(es_conn, body, s, f)
        est_mat = (mat_dur or 0.0) * pf
        extra_ratios[name] = (1.0 / pf) if pf > 0 else 1.0
    est_query = 0.0
    for i in survivor_idx:
        est_query += per_q.get(i, 0.0) * _scale_factor(
            es_conn, parts[i], s, f, extra_ratios)
    return est_mat + est_query, est_mat, est_query, False, False


def _index_survivors(run_indices, parts):
    """Chunk ``parts[i] for i in run_indices`` into batches, each tagged with its
    ORIGINAL index so ranking / row attribution stays stable across passes."""
    sub_parts = [parts[i] for i in run_indices]
    chunks = _chunker.make_chunks(sub_parts)
    out, pos = [], 0
    for chunk in chunks:
        out.append([(run_indices[pos + j], p) for j, p in enumerate(chunk)])
        pos += len(chunk)
    return out


def _run_survivor_batches(conn, prefix, run_indices, parts, sql_params, *,
                          logger, kind, where, progress=False):
    """Materialize ``prefix`` on ``conn`` and run ``parts[run_indices]`` as
    batches with NO interactive pause (used for the larger-sample and full
    escalation passes). ``progress`` shows DuckDB's progress bar around the
    (long) full-data materialization. Returns ``(combined_df, per_q, mat_dur)``."""
    ctx = _progress_bar(conn) if progress else contextlib.nullcontext()
    with ctx:
        eff, mat_dur = _materialize_and_report(
            conn, prefix, where=where, n_queries=len(run_indices))
    indexed = _index_survivors(run_indices, parts)
    combined, _, _, per_q = _run_batches(
        conn, eff, indexed, sql_params,
        total_queries=len(run_indices), logger=logger, kind=kind,
    )
    return combined, per_q, mat_dur


def _ask_proceed(question):
    """Print ``question`` and block on stdin for a yes/no answer. Returns ``True``
    only for an explicit yes; EOF / no input / anything else is ``False`` (do not
    proceed), so the full data is never touched without an explicit yes.

    A blank line is printed first, separating the results shown above from this
    interaction prompt."""
    print(flush=True)  # separator: results block -> interaction prompt
    try:
        answer = input(question)
    except EOFError:
        print("(no input available; treating as 'N' — not proceeding.)", flush=True)
        return False
    except Exception:
        return False
    return answer.strip().lower() in ("y", "yes")


def _print_results(title, df):
    """Print a labelled result frame in FULL — every row and every cell, no
    truncation — so the caller sees the complete results before deciding whether
    to proceed. ``max_rows=None`` keeps all rows; ``max_colwidth=None`` keeps
    long cell values (e.g. multi-attribute determinant strings) uncut."""
    print(f"{title}:", flush=True)
    print(df.to_string(index=False, max_rows=None, max_colwidth=None), flush=True)


# A loop can produce thousands of rows; printing them all overflows the caller's
# tool-output token budget, which then blind-truncates the middle. So loop result
# displays are capped to the top rows (``df`` is already ordered by order_by, so
# these are the top-ranked ones); the full result is still RETURNED by the call.
# Task-specific via DUCKLOOP_ROW_CAP (set by the runner from the task name):
# default 100, 50 for habitual_returner_discovery.
_ROW_DISPLAY_CAP = int(os.environ.get("DUCKLOOP_ROW_CAP") or 100)

# On-screen output budget for the result table. codex truncates exec output at a
# ~10 KiB BYTE cap (not the nominal 10k-token budget), so we size the RENDERED
# table in UTF-8 BYTES and keep it under a fraction of that cap (0.75 by default)
# to leave room for the surrounding log lines + [Y/N] prompt + estimation error.
# Both are env-tunable.
_OUTPUT_BYTE_CAP = int(os.environ.get("DUCKLOOP_OUTPUT_BYTE_CAP") or 10240)           # ~10 KiB
_DISPLAY_BYTE_BUDGET = int(os.environ.get("DUCKLOOP_DISPLAY_BYTE_BUDGET")
                           or round(0.75 * _OUTPUT_BYTE_CAP))                         # ~7.5 KiB
# Max leading elements shown per non-atomic (list/struct/map) cell. The adaptive
# display searches k in [1, _MAX_CELL_ELEMS]; a cell with <= k elements prints in
# full. Atomic and string cells are ALWAYS shown in full.
_MAX_CELL_ELEMS = 16


def _print_results_capped(title, df, cap=_ROW_DISPLAY_CAP):
    """Display the result within the on-screen byte budget (``_DISPLAY_BYTE_BUDGET``).

    Shows at most ``cap`` rows and, when a full render would overflow the budget,
    shrinks each NON-ATOMIC cell (list/array/struct/map) to its first ``k``
    elements (k in [1, _MAX_CELL_ELEMS]); if even k=1 for ``cap`` rows overflows,
    fewer rows are shown instead. Atomic and string cells are always shown in
    full. Returns ``True`` if anything was hidden (fewer rows than ``df``, or any
    cell truncated) so the caller can spill the full result to CSV. The query's
    returned DataFrame is never modified."""
    total = len(df)
    n = min(cap, total)
    if n == 0:
        print(f"{title}:", flush=True)
        print(df.to_string(index=False, max_rows=None, max_colwidth=None), flush=True)
        return False
    sizer = _RowSizer(df, n)
    rows, k = _plan_display(sizer, n, _DISPLAY_BYTE_BUDGET)
    # Render the chosen (rows, k) — non-atomic cells rendered by us (k=0 => full)
    # so the text matches what we budgeted and numpy/pandas never silently
    # abbreviates an array cell — then VERIFY against the actual byte length and
    # trim rows if the width estimate under-shot (padding variance), so the
    # printed table never exceeds the byte budget.
    def _render(nrows):
        d = df.head(nrows)
        if sizer.has_nonatomic:
            d = d.copy()
            for col, kind in sizer.kinds.items():
                if kind == "nonatomic":
                    d[col] = [_render_cell(v, k) for v in d[col]]
        return d.to_string(index=False, max_rows=None, max_colwidth=None)
    body = _render(rows)
    while rows > 1 and len(body.encode("utf-8")) > _DISPLAY_BYTE_BUDGET:
        shrink = rows * _DISPLAY_BYTE_BUDGET // max(1, len(body.encode("utf-8")))
        rows = max(1, min(shrink, rows - 1))
        body = _render(rows)
    cell_trunc = k > 0 and sizer.has_nonatomic
    truncated = (rows < total) or cell_trunc
    notes = []
    if rows < total:
        notes.append(f"first {rows} of {total} rows")
    if cell_trunc:
        notes.append(f"first {k} of each list/struct column")
    print(f"{title} (showing {', '.join(notes)}):" if notes else f"{title}:", flush=True)
    print(body, flush=True)
    return truncated


# When a result has MORE rows than the on-screen cap (``_ROW_DISPLAY_CAP``), the
# FULL (uncapped) result is also written to a CSV in the agent's workspace (cwd =
# work/) and a pointer line is printed after the capped table — so the CSV appears
# exactly when the display is truncated. The on-screen output is unchanged.


_TOKENIZER = None


def _count_tokens(text: str) -> int:
    """Approximate token count of ``text`` using the ``o200k_base`` encoding —
    the tokenizer the codex harness uses for the GPT-4o/5 model family — so the
    figure matches how codex counts tool-output tokens. For a large CSV the count
    is extrapolated from a fixed-size prefix (rows are homogeneous) to bound the
    cost. Falls back to a ~4-chars/token estimate if ``tiktoken`` is unavailable."""
    global _TOKENIZER
    if _TOKENIZER is None:
        try:
            import tiktoken
            _TOKENIZER = tiktoken.get_encoding("o200k_base")
        except Exception:
            _TOKENIZER = False
    if _TOKENIZER:
        try:
            _SAMPLE = 2_000_000
            if len(text) > _SAMPLE:
                n = len(_TOKENIZER.encode(text[:_SAMPLE], disallowed_special=()))
                return round(n * len(text) / _SAMPLE)
            return len(_TOKENIZER.encode(text, disallowed_special=()))
        except Exception:
            pass
    return max(1, len(text) // 4)


# A dumped CSV: its filename plus the token count (o200k_base) and physical line
# count of its content, so callers can tell the agent how large the full result
# is — "stored in <csv> (~N tokens, M lines)".
_Dump = namedtuple("_Dump", ["path", "tokens", "lines"])


# ── adaptive result display (token-budgeted, first-k for non-atomic cells) ──────
def _is_ensemble(v):
    """A non-atomic cell: an ordered sequence (LIST/ARRAY -> list/tuple/ndarray)
    or a key-value map (STRUCT/MAP -> dict). Excludes str/bytes (their own class)."""
    if isinstance(v, (str, bytes, bytearray)):
        return False
    if isinstance(v, (list, tuple, set, dict)):
        return True
    return hasattr(v, "__len__") and hasattr(v, "__iter__")  # e.g. numpy.ndarray


def _render_cell(v, k):
    """Render a cell showing the first ``k`` elements of a non-atomic value
    (``k == 0`` => all), with a ``… (+M)`` marker when truncated. Atomic/string
    values render in full via ``str``."""
    if v is None:
        return ""
    if not _is_ensemble(v):
        return str(v)
    if isinstance(v, dict):
        items = list(v.items()); m = len(items)
        show = items if k == 0 else items[:min(k, m)]
        more = m - len(show)
        body = ", ".join(f"{a}: {b}" for a, b in show)
        return "{" + body + (f", … (+{more})" if more else "") + "}"
    seq = list(v); m = len(seq)
    show = seq if k == 0 else seq[:min(k, m)]
    more = m - len(show)
    body = ", ".join(str(e) for e in show)
    return "[" + body + (f", … (+{more})" if more else "") + "]"


def _classify_columns(df):
    """Map each column to 'atomic' | 'string' | 'nonatomic' from its first
    non-null cell (all rows of a column share a DuckDB type)."""
    kinds = {}
    for col in df.columns:
        cell = None
        for v in df[col]:
            if v is None or (isinstance(v, float) and math.isnan(v)):
                continue
            cell = v
            break
        if _is_ensemble(cell):
            kinds[col] = "nonatomic"
        elif isinstance(cell, (str, bytes, bytearray)):
            kinds[col] = "string"
        else:
            kinds[col] = "atomic"
    return kinds


def _cell_bytes(v, k):
    """UTF-8 byte length of a rendered cell — codex caps exec output on BYTES."""
    return len(_render_cell(v, k).encode("utf-8"))


class _RowSizer:
    """Sizes the rendered table in UTF-8 BYTES (codex caps exec output at ~10 KiB).
    Models pandas' column padding: every cell in a column renders at that column's
    WIDEST cell, so a rendered row's byte-width is constant = sum of per-column max
    widths. Per-column max widths are precomputed once; ``row_width(k)`` is
    O(#columns). ``k`` = leading elements shown per non-atomic cell."""

    def __init__(self, df, n):
        self.n = n
        self.kinds = _classify_columns(df)
        self.has_nonatomic = any(v == "nonatomic" for v in self.kinds.values())
        head = df.head(n)
        self._atomic = {}   # col -> max byte-width
        self._string = {}   # col -> max byte-width
        self._nonat = {}    # col -> {k: max byte-width}
        for col in df.columns:
            vals = list(head[col])
            hdr = len(str(col).encode("utf-8"))          # the header cell's width
            kind = self.kinds[col]
            if kind == "atomic":
                self._atomic[col] = max([hdr] + [_cell_bytes(v, 0) for v in vals])
            elif kind == "string":
                self._string[col] = max([hdr] + [_cell_bytes(v, 0) for v in vals])
            else:
                self._nonat[col] = {kk: max([hdr] + [_cell_bytes(v, kk) for v in vals])
                                    for kk in range(0, _MAX_CELL_ELEMS + 1)}
        self._ncols = len(df.columns)

    def row_width(self, k):
        """Rendered byte-width of ONE row at cell-truncation ``k`` (constant across
        rows due to column padding), incl. ~2 separator bytes per column gap."""
        w = sum(self._atomic.values()) + sum(self._string.values())
        for d in self._nonat.values():
            w += d[k if k <= _MAX_CELL_ELEMS else _MAX_CELL_ELEMS]
        return w + 2 * self._ncols + 1

    def total(self, n_rows, k):
        return (n_rows + 1) * self.row_width(k)          # + 1 header row


def _plan_display(sizer, n_rows, budget):
    """Return (rows_to_show, k): keep all n_rows with full cells if they fit; else
    shrink non-atomic cells to the largest k in [1, _MAX_CELL_ELEMS] that fits;
    else (even k=1 overflows) show fewer rows at k=1. Rows all cost the same
    rendered width, so the row count is a division. A render-and-verify pass in
    the caller corrects any residual estimate error."""
    if n_rows == 0:
        return 0, 0
    if sizer.total(n_rows, 0) <= budget:
        return n_rows, 0
    if sizer.total(n_rows, 1) > budget:
        rows = max(1, budget // sizer.row_width(1) - 1)   # -1 for the header row
        return min(rows, n_rows), 1
    lo, hi, best = 1, _MAX_CELL_ELEMS, 1     # largest k in [1, MAX] with total <= budget
    while lo <= hi:
        mid = (lo + hi) // 2
        if sizer.total(n_rows, mid) <= budget:
            best = mid; lo = mid + 1
        else:
            hi = mid - 1
    return n_rows, best


def _write_csv_claiming(df, base, text=None):
    """Write ``df`` (or the pre-rendered CSV ``text``, when given) to
    ``<base>.csv`` in the current working directory (the agent's ``work/``),
    claiming the name atomically (``O_EXCL``, so two writers that hit the same
    name — even in different processes — never write to the same file; the loser
    falls through to the next ``_N`` suffix). Returns the filename, or ``None`` on
    any write error (so a failed dump never breaks the sweep)."""
    try:
        candidate = f"{base}.csv"
        n = 2
        while True:
            try:
                fd = os.open(candidate, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
                break
            except FileExistsError:
                candidate = f"{base}_{n}.csv"
                n += 1
        with os.fdopen(fd, "w", newline="") as fh:
            if text is not None:
                fh.write(text)
            else:
                df.to_csv(fh, index=False)
        return candidate
    except Exception:
        return None


def _dump_full_result(df, n_batches=None):
    """Write the FULL (uncapped) result to an ``<HHMMSS>.csv`` file in the current
    working directory (the agent's ``work/``) and return a ``_Dump`` (its filename
    + the token count and line count of the CSV content), or ``None`` on error.
    Called by the display path exactly when the on-screen table was truncated
    (fewer rows and/or shrunk cells), so the full result is always recoverable.
    ``n_batches`` is accepted but unused. The filename is the wall-clock time
    (hour/minute/second)."""
    if df is None:
        return None
    csv_text = df.to_csv(index=False)
    path = _write_csv_claiming(df, time.strftime("%H%M%S"), text=csv_text)
    return _Dump(path, _count_tokens(csv_text), csv_text.count("\n")) if path is not None else None


def _dump_discarded(rows, cols, results_csv):
    """Write ALL timed-out (discarded) candidates ``rows`` (columns ``cols``) to a
    CSV, so the console preview can show only the first few. Named after the
    sweep's results CSV with a ``_discarded`` suffix (``<results>_discarded.csv``),
    or a fresh ``<HHMMSS>_discarded.csv`` (same naming rule) when the results were
    small enough not to be dumped. Returns a ``_Dump`` (filename + the token count
    of the CSV content), or ``None`` on error."""
    try:
        df = _pd.DataFrame(list(rows), columns=cols)
        base = (results_csv[:-len(".csv")] if results_csv and results_csv.endswith(".csv")
                else time.strftime("%H%M%S")) + "_discarded"
        csv_text = df.to_csv(index=False)
        path = _write_csv_claiming(df, base, text=csv_text)
        return _Dump(path, _count_tokens(csv_text), csv_text.count("\n")) if path is not None else None
    except Exception:
        return None


class _ExecResult:
    """A minimal, duckdb-cursor-like holder for the DataFrame chosen by an
    interactive ``con.execute`` (sample result, or full result if the caller
    proceeded). Supports the common fetch methods so ``con.execute(q).df()`` /
    ``.fetchall()`` / ``.fetchone()`` keep working. ``df`` is ``None`` for a
    statement with no result set (e.g. DDL)."""

    def __init__(self, df):
        self._df = df
        self._rows = None
        self._pos = 0

    def df(self):
        return self._df

    fetchdf = df
    fetch_df = df

    def _materialize_rows(self):
        if self._rows is None:
            self._rows = ([] if self._df is None
                          else list(self._df.itertuples(index=False, name=None)))
        return self._rows

    def fetchall(self):
        rows = self._materialize_rows()
        out = rows[self._pos:]
        self._pos = len(rows)
        return out

    def fetchone(self):
        rows = self._materialize_rows()
        if self._pos < len(rows):
            r = rows[self._pos]
            self._pos += 1
            return r
        return None

    def fetchmany(self, size=1):
        rows = self._materialize_rows()
        chunk = rows[self._pos:self._pos + size]
        self._pos += len(chunk)
        return chunk

    def __iter__(self):
        return iter(self._materialize_rows())


# ── order_by / top_p validation ─────────────────────────────────────────────

def _normalize_order_by(order_by):
    """Validate/normalize ``order_by`` into ``(col, "asc"|"desc")`` pairs."""
    if not order_by:
        raise ValueError(
            "duckloop: order_by must be a non-empty list of "
            "(column, 'asc'|'desc') pairs."
        )
    norm = []
    for item in order_by:
        if isinstance(item, str):
            col, direction = item, "asc"
        else:
            seq = tuple(item)
            col = seq[0]
            direction = seq[1] if len(seq) > 1 else "asc"
        direction = str(direction).strip().lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"duckloop: order_by direction must be 'asc' or 'desc', "
                f"got {direction!r} for column {col!r}."
            )
        norm.append((str(col), direction))
    return norm


def _normalize_top_p(top_p, order_cols):
    """Validate/normalize ``top_p`` into an ordered list of ``(col, threshold)``
    and check every column also appears in ``order_by``."""
    if not top_p:
        raise ValueError(
            "duckloop: top_p must be a non-empty list of (column, threshold) "
            "pairs when set."
        )
    order_names = {c for c, _ in order_cols}
    pairs = []
    for item in top_p:
        seq = tuple(item)
        if len(seq) != 2:
            raise ValueError(
                f"duckloop: each top_p entry must be a (column, threshold) "
                f"pair, got {item!r}."
            )
        col, threshold = str(seq[0]), seq[1]
        if col not in order_names:
            raise ValueError(
                f"duckloop: top_p column {col!r} is not in order_by "
                f"{sorted(order_names)}; every top_p column must appear in "
                f"order_by."
            )
        pairs.append((col, threshold))
    return pairs


# ── connection / sample-db plumbing ─────────────────────────────────────────

def _database_path(conn):
    """The file path backing the connected (default) database, or ``None``
    for an in-memory database."""
    row = conn.execute(
        "SELECT path FROM duckdb_databases() WHERE database_name = current_database()"
    ).fetchone()
    return row[0] if row else None


def _open_full_connection(original_path, threads, memory_limit, forbid_spill=False):
    """Open a read-only connection to the ORIGINAL (full) database for the
    confirmation pass, mirroring ``threads`` / ``memory_limit`` so its timings
    are comparable to the sample loop's. The full data is only ever read, so
    this connection is always read-only regardless of the mode the caller chose
    for its (sample-backed) connection.

    When ``forbid_spill`` is set, disk spilling is disabled on the connection
    (``max_temp_directory_size='0B'``) so any operation that would spill raises a
    deterministic error instead of writing temp files. Used for the SAMPLE tiers
    (the larger sample), where spilling to disk is not allowed."""
    con = duckdb.connect(str(original_path), read_only=True)
    if threads is not None:
        try:
            con.execute(f"PRAGMA threads={int(threads)}")
        except Exception:
            pass
    if memory_limit is not None:
        try:
            con.execute(f"PRAGMA memory_limit='{memory_limit}'")
        except Exception:
            pass
    if forbid_spill:
        try:
            con.execute("SET max_temp_directory_size='0B'")
        except Exception:
            pass
    _set_progress_bar(con, False)
    return con


# Every pass MUST run in memory: spilling to disk is not allowed on the small
# sample, the larger sample, OR the full data — a spilling validation is the
# cost/latency trap we want to forbid. Each connection is opened with spilling
# disabled (``max_temp_directory_size='0B'``); if a query would spill, DuckDB
# raises, we catch it, and surface the tier-specific message below.
def _spill_msg(where):
    """The 'spill not allowed' message for a tier — ``where`` is a noun phrase
    such as 'the small sample', 'the larger sample', or 'the full data'."""
    return f"this query would spill to disk on {where}, which is not allowed"


def _is_spill_error(exc):
    """True if ``exc`` is a would-spill failure. With spilling disabled
    (``max_temp_directory_size='0B'``) an operation that needs to spill surfaces
    either as an explicit temp/spill error OR as a plain out-of-memory (it hit the
    memory limit and could not offload to disk). Both mean "this would spill",
    which we forbid. Also matches the legacy read-only temp-dir artifact."""
    m = str(exc).lower()
    return any(s in m for s in (
        "max_temp_directory_size", "temporary directory", "temporary file",
        "failed to create directory", "could not write", "offload",
        "read-only file system", "out of memory", "could not allocate",
    ))


# ── batched execution ───────────────────────────────────────────────────────

def _wrap(idx, part):
    """Tag a query's rows with its index so a batch's ``UNION ALL`` stays
    attributable to the query that produced each row."""
    return f"SELECT {idx} AS {_QIDX}, _dl.* FROM (\n{part}\n) AS _dl"


# The batched progress table (done/elapsed/avg/ETA) is throttled to at most one
# row per this many seconds, so a many-thousand-batch sweep doesn't flood the
# caller's output (which truncates, hiding the final results). The last batch of
# each pass always prints, so completion is shown immediately.
_PROGRESS_PRINT_INTERVAL_S = 10.0


def _run_batches(conn, eff_prefix, indexed_chunks, sql_params, *, total_queries,
                 logger, kind, start_ran=0, start_elapsed=0.0, batch_index_offset=0):
    """Run each chunk as one batched ``UNION ALL`` query (rows tagged with
    ``_QIDX``), timing each batch and printing a compact progress table — a
    header row (``done | elapsed | avg/q | ETA``) then an accumulating row at
    most once every ``_PROGRESS_PRINT_INTERVAL_S`` seconds (the final batch of
    each pass always prints, so completion is shown immediately).

    Can be called incrementally: pass the running ``start_ran`` / ``start_elapsed``
    and a ``batch_index_offset`` so a later call continues the same accumulating
    table (the header is printed only once, before global batch 0). This lets the
    orchestrator run the first batch, pause for an interaction, then resume.

    ``indexed_chunks`` is a list of chunks, each a list of ``(index, part)``
    pairs. ``kind`` is ``"sample"`` or ``"full"`` (log events). Returns
    ``(combined_df_or_None, ran, elapsed, per_q)`` — the combined DataFrame
    carrying ``_QIDX`` plus the user columns (``None`` if no chunks were run),
    and ``per_q`` mapping each query index to its per-instance time
    (``batch_dur / batch_size``), used by the full-data estimator."""
    dfs = []
    ran = start_ran
    elapsed = start_elapsed
    per_q = {}
    last_print = time.perf_counter()  # throttle window start for the progress table
    n_chunks = len(indexed_chunks)
    for local_i, chunk in enumerate(indexed_chunks):
        batch_index = batch_index_offset + local_i
        wrapped = [_wrap(idx, part) for idx, part in chunk]
        sql = eff_prefix + _SEPARATOR.join(wrapped)
        if logger is not None:
            logger.event("batch_start", kind=kind, batch_index=batch_index, n_parts=len(chunk))
        t0 = time.perf_counter()
        df = conn.execute(sql, sql_params).df()
        dur = time.perf_counter() - t0
        if logger is not None:
            logger.event("batch_end", kind=kind, batch_index=batch_index, n_parts=len(chunk))
        dfs.append(df)

        # Per-instance sample time = this batch's duration / its query count.
        per_query = dur / len(chunk) if chunk else 0.0
        for idx, _part in chunk:
            per_q[idx] = per_query

        ran += len(chunk)
        elapsed += dur
        avg = elapsed / ran if ran else 0.0
        eta = max(total_queries - ran, 0) * avg
        if local_i == 0:
            # Header row at the start of each (sub-)pass — including the resumed
            # run after an interaction.
            print(
                f"\t{'done':>9}  {'elapsed':>10}  {'avg/q':>10}  {'ETA':>10}",
                flush=True,
            )
        # Print the accumulating row at most once per _PROGRESS_PRINT_INTERVAL_S
        # seconds; the LAST batch of this pass always prints so completion shows
        # immediately (avoids one row per batch flooding — and truncating — the
        # caller's output on a many-thousand-batch sweep).
        now = time.perf_counter()
        if local_i == n_chunks - 1 or (now - last_print) >= _PROGRESS_PRINT_INTERVAL_S:
            print(
                f"\t{f'{ran}/{total_queries}':>9}  {_fmt_dur(elapsed):>10}  "
                f"{_fmt_dur(avg):>10}  {_fmt_dur(eta):>10}",
                flush=True,
            )
            last_print = now
    if not dfs:
        return None, ran, elapsed, per_q
    combined = _pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]
    return combined, ran, elapsed, per_q


def _materialize_and_report(conn, prefix, where, *, n_queries=None):
    """Materialize ``prefix`` on ``conn`` for the ``where`` run (``"estimation"``
    or ``"full data"``) and return ``(eff_prefix, duration_s)``. When a CTE temp
    table is actually built, print the timed "Materializing prefix as a temp
    table <name> for the <where> run..." lines and return its build time; a
    non-CTE prefix (a bare table name) materializes nothing, prints nothing, and
    returns ``0.0``.

    Shortcut: a pass that runs a SINGLE query (``n_queries == 1``) gains nothing
    from a reusable temp table, so a CTE prefix is INLINED into that one query
    (eff_prefix = the CTE text, build time 0) instead of being materialized —
    which avoids the temp-table build/write that, on the full data, is the
    dominant cost. The CTE's cost is then folded into that query's own runtime."""
    cte = _materialize.parse_cte_prefix(conn, prefix)
    if cte is not None:
        if n_queries == 1:
            # No reuse to amortize -> inline the CTE into the single query.
            return prefix, 0.0
        # Report the name(s) before doing the work, so the header prints at the
        # *start* of materialization (every CTE in the prefix is materialized).
        names = ", ".join(n for n, _b, _a in _materialize.parse_ctes(conn, prefix))
        print(
            f"Materializing prefix as temp table(s) {names} for the {where} run...",
            flush=True,
        )
        t0 = time.perf_counter()
        eff, _ = _materialize.materialize_prefix(conn, prefix)
        dur = time.perf_counter() - t0
        print(f"\t{_fmt_dur(dur)}", flush=True)
        return eff, dur
    eff, _ = _materialize.materialize_prefix(conn, prefix)
    return eff, 0.0


# ── indexing helpers ─────────────────────────────────────────────────────────

def _index_chunks(chunks):
    """Pair each part with its global (flat) query index, preserving grouping:
    ``[[p0, p1], [p2]] -> [[(0,p0),(1,p1)], [(2,p2)]]``."""
    out, gidx = [], 0
    for chunk in chunks:
        out.append([(gidx + j, part) for j, part in enumerate(chunk)])
        gidx += len(chunk)
    return out


# ── ranking / selection over one-row-per-query frames ────────────────────────

def _one_row_per_query(combined, n_queries):
    """True iff every query produced exactly one row."""
    counts = combined[_QIDX].value_counts()
    return len(counts) == n_queries and not (counts != 1).any()


def _rank(combined, order_cols):
    """Sort a one-row-per-query frame by ``order_cols`` (``_QIDX`` breaks ties
    so the order is deterministic)."""
    key_cols = [c for c, _ in order_cols]
    ascending = [d == "asc" for _, d in order_cols]
    return combined.sort_values(
        by=key_cols + [_QIDX], ascending=ascending + [True], kind="mergesort"
    ).reset_index(drop=True)


def _candidate_tracker(qids, param_keys, param_combos):
    """Build the candidate-tracker frame: one column per loop variable (named
    exactly as the ``con.loop`` kwarg), each row valued with that query's
    loop-variable combination, mapped from its ``_QIDX`` (= the global part
    index into ``param_combos``). Returns ``None`` when there are no loop
    variables (e.g. a template with no ``{name}`` placeholders).

    Multi-row collapse: when a query spans several consecutive rows (a
    ``GROUP BY`` result), only the FIRST row of that run carries the combo
    values; the trailing rows are left blank ('') so the tracker reads like a
    grouped display instead of repeating the same candidate on every row. A
    genuinely unknown query (``_QIDX`` out of range / unparseable) stays
    ``None`` — distinct from the intentional '' of a same-query repeat."""
    if not param_keys or param_combos is None:
        return None
    n = len(param_combos)
    unknown = (None,) * len(param_keys)
    repeat = ("",) * len(param_keys)
    rows = []
    prev = object()  # sentinel: never equal to a real query index
    for q in qids:
        try:
            qi = int(q)
            combo = tuple(param_combos[qi]) if 0 <= qi < n else unknown
        except (TypeError, ValueError):
            qi, combo = None, unknown
        rows.append(repeat if (qi is not None and qi == prev) else combo)
        prev = qi
    return _pd.DataFrame(rows, columns=list(param_keys))


def _finalize(combined, order_cols, param_keys=None, param_combos=None):
    """Drop the internal ``_QIDX`` tag and return the rows, PREPENDED with the
    candidate-tracker columns (one per loop variable, named as the ``con.loop``
    kwarg, valued with each row's swept combination) so every printed/returned
    result identifies which candidate produced each row — the template need not
    emit any label. When ``order_by`` was given AND all its columns are present,
    sort by it first (``_QIDX`` breaks ties) so an untrimmed / short-circuit /
    fallback return still honors ``order_by``. The order_by columns may be ABSENT
    on the multi-row fallback (whose query schema can differ from the aggregate
    case) — then the rows are returned unsorted rather than raising."""
    if order_cols is not None:
        key_cols = [c for c, _ in order_cols]
        if all(c in combined.columns for c in key_cols):
            combined = _rank(combined, order_cols)
    combined = combined.reset_index(drop=True)
    tracker = _candidate_tracker(combined[_QIDX].tolist(), param_keys, param_combos)
    out = combined.drop(columns=[_QIDX]).reset_index(drop=True)
    if tracker is not None:
        out = _pd.concat([tracker, out], axis=1)
    return out


def _keys_equal(a, b):
    """Row-key equality treating NULL == NULL as equal. NA-safe: handles float
    ``NaN`` *and* pandas nullable ``pd.NA`` (an ``order_by`` column that is SQL
    NULL — e.g. ``MAX(...)`` over an empty group — arrives as ``pd.NA``, and
    ``pd.NA != y`` returns ``pd.NA``, whose truth value would raise
    "boolean value of NA is ambiguous")."""
    for x, y in zip(a, b):
        xn, yn = _pd.isna(x), _pd.isna(y)
        if xn or yn:
            if xn != yn:
                return False        # exactly one is null -> not equal
            continue                # both null -> equal
        if x != y:
            return False
    return True


def _topk_m(k, result_size):
    """Row target for a ``top_k`` ratio: ``int(k * result_size)`` (no floor).

    Computed ONCE from the sample loop's result size and reused for the
    full-data pass, so re-selecting on the (smaller) survivor set never
    shrinks the target further. A target of ``0`` is handled by the caller
    (it short-circuits to returning all sample rows)."""
    return int(k * result_size)


def _select_top_k(ranked, key_cols, m):
    """Return the set of ``_QIDX`` kept by the ``top_k`` rule for a target of
    ``m`` rows (whole tied-value groups; top group always included in full)."""
    n = len(ranked)
    keys = list(ranked[key_cols].itertuples(index=False, name=None))
    qids = ranked[_QIDX].tolist()
    selected = []
    cum = 0
    i = 0
    first = True
    while i < n:
        j = i
        while j < n and _keys_equal(keys[j], keys[i]):
            j += 1
        size = j - i
        if first or cum + size <= m:
            selected.extend(qids[i:j])
            cum += size
            first = False
            i = j
        else:
            break
    return set(selected)


def _select_top_p(ranked, order_cols, top_p_pairs):
    """Return the set of ``_QIDX`` kept by scanning ``order_by`` columns and
    narrowing to rows within each column's ``top_p`` threshold."""
    thresholds = dict(top_p_pairs)
    cur = ranked
    for col, direction in order_cols:
        if col in thresholds:
            p = thresholds[col]
            mask = (cur[col] <= p) if direction == "asc" else (cur[col] >= p)
            # A NULL (pd.NA) value is "unknown" -> treat as NOT within the
            # threshold. Also avoids boolean-indexing with a nullable mask that
            # still holds NA ("Cannot mask with ... NA" in modern pandas).
            cur = cur[mask.fillna(False).astype(bool)]
    return set(cur[_QIDX].tolist())


def _selected_indices(ranked, order_cols, m, top_p_pairs):
    """Combine ``top_k`` / ``top_p`` selections (their **intersection** when
    both are given). ``m`` is the ``top_k`` row target (``None`` when
    ``top_k`` is not set). The result may be empty — no row is force-kept."""
    key_cols = [c for c, _ in order_cols]
    sets = []
    if m is not None:
        sets.append(_select_top_k(ranked, key_cols, m))
    if top_p_pairs is not None:
        sets.append(_select_top_p(ranked, order_cols, top_p_pairs))
    if sets:
        return set.intersection(*sets)
    # Neither knob constrains (should not happen once trimming is requested):
    # no restriction — keep every query.
    return set(ranked[_QIDX].tolist())


# ── entry point ──────────────────────────────────────────────────────────────

def _survivor_desc(trimmed, top_k, top_p, n):
    """Human label for a surviving query set at a gate prompt."""
    if not trimmed:
        return f"all {n} queries"
    labels, values = [], []
    if top_k is not None:
        labels.append("top_k"); values.append(f"{top_k:g}")
    if top_p is not None:
        labels.append("top_p"); values.append(f"{top_p}")
    return f"the {'/'.join(labels)}={'/'.join(values)} ({n}) queries"


# ── wrap_pool: regular prefix table + worker pool with a per-query timeout ─────
# The prefix is materialized as a REGULAR table (column stats -> filter-then-join,
# not the stats-less TEMP table's join-then-filter fan-out) directly in the
# read-WRITE sample connection, so the pool's sibling cursors all see it (a TEMP
# table is per-connection). Parts run INDIVIDUALLY across a cursor pool, each with
# a per-query timeout: a query that overruns is interrupted and DISCARDED — these
# are the low-NDV dimension-key self-joins (join on ~17-value keys -> near-Cartesian
# blow-up) that dominate the runtime and carry the least analytic signal. Applies
# to the SMALL sample pass only; the larger/full tiers keep wrap's TEMP+batched path.
_POOL_WORKERS = 8
# The small-sample pass is bounded to _SMALL_PASS_LIMIT seconds via a DYNAMIC
# per-query timeout: worst case (every query runs to the limit) the pooled makespan
# is n_queries * timeout / workers, so  timeout = _SMALL_PASS_LIMIT * workers /
# n_queries. Most queries finish in ms, so the real pass is far under the cap; the
# timeout only kills the low-NDV dimension-key blow-ups. (Watch: for very large
# sweeps this can drop below ~2 s — the point where meaningful customer-key queries
# start getting clipped under pool contention.)
_SMALL_PASS_LIMIT = 200.0

# How many discarded (timed-out) candidates to print inline; when there are MORE
# than this, the full list is written to a ``_discarded.csv`` instead.
_DISCARD_PREVIEW = 1


def _per_query_timeout(n_queries, workers=_POOL_WORKERS):
    """Per-query timeout that keeps the pooled small pass within _SMALL_PASS_LIMIT."""
    return _SMALL_PASS_LIMIT * workers / max(int(n_queries), 1)


def _materialize_pool(conn, prefix, where):
    """Materialize the prefix's CTE(s) as REGULAR table(s) in the (read-write)
    sample connection (so the pool's sibling cursors all see them). EVERY CTE in
    the ``WITH`` clause is materialized -- via the shared ``materialize_prefix``
    (``temp=False``) -- so a per-query template may reference any of them, not
    only the terminal one. Returns ``(eff_prefix, mat_dur)`` -- ``eff=""`` when
    materialized (parts reference the tables directly), else the prefix unchanged
    (empty / non-CTE -> inline).

    No collision guard is needed: ``CREATE OR REPLACE TABLE`` is idempotent, so
    re-materializing over a leftover table from an earlier con.loop (the sample is
    a persistent read-write copy shared across the agent's script runs) simply
    refreshes it. The agent knows the real base-table names and won't alias a
    prefix CTE onto one."""
    text = prefix.strip() if prefix else ""
    if not text:
        return prefix, 0.0
    ctes = _materialize.parse_ctes(conn, prefix)
    if not ctes:
        # Not a WITH-CTE -> a bare existing-table name (or an error). Delegate to
        # the shared materializer, which references the table directly (eff="",
        # no materialization) or raises a clear message. (Without this, a
        # base-table prefix returned eff=prefix and the pool prepended the table
        # name to every query -> "Parser Error: syntax error".)
        eff, _tbl = _materialize.materialize_prefix(conn, prefix, temp=False)
        return eff, 0.0
    names = ", ".join(n for n, _b, _a in ctes)
    print(f"Materializing prefix as regular table(s) {names} for the {where} run...",
          flush=True)
    t0 = time.perf_counter()
    _materialize.materialize_prefix(conn, prefix, temp=False)
    dur = time.perf_counter() - t0
    print(f"\t{_fmt_dur(dur)}", flush=True)
    return "", dur


def _run_pool(conn, eff_prefix, indexed_chunks, sql_params, *, total_queries,
              logger, kind, workers=_POOL_WORKERS, start_ran=0, start_elapsed=0.0,
              batch_index_offset=0):
    """Run each part INDIVIDUALLY across a ``workers``-cursor pool with a per-query
    timeout (``cursor.interrupt`` from a ``threading.Timer``) sized so the whole
    pooled pass stays within ``_SMALL_PASS_LIMIT``; a query that overruns is
    discarded. Returns
    ``(combined_df_or_None, ran, elapsed_wall, per_q, discarded)`` -- ``per_q`` holds
    only COMPLETED queries; ``discarded`` is the list of timed-out query indices."""
    items = [(idx, part) for chunk in indexed_chunks for (idx, part) in chunk]
    results, per_q, discarded = {}, {}, []
    lock = threading.Lock()
    _tl = threading.local()
    timeout = _per_query_timeout(total_queries, workers)   # dynamic: keeps pass <= limit

    def _run_one(item):
        idx, part = item
        if getattr(_tl, "cur", None) is None:
            _tl.cur = conn.cursor()
        cur = _tl.cur
        fired = {"v": False}
        def _kill():
            fired["v"] = True
            try:
                cur.interrupt()
            except Exception:
                pass
        timer = threading.Timer(timeout, _kill)
        t0 = time.perf_counter()
        timer.start()
        try:
            df = cur.execute(eff_prefix + _wrap(idx, part), sql_params).df()
            dt = time.perf_counter() - t0
            with lock:
                results[idx] = df
                per_q[idx] = dt
            if fired["v"]:          # timer fired in the finish window -> drop cursor
                _tl.cur = None       # (a pending interrupt would hit the next query)
        except Exception:
            if fired["v"]:
                with lock:
                    discarded.append(idx)
                _tl.cur = None
            else:
                raise
        finally:
            timer.cancel()

    def _row(ran_now, elapsed_now):   # one progress-table row (incl. running kills)
        avg = elapsed_now / ran_now if ran_now else 0.0
        eta = max(total_queries - ran_now, 0) * avg
        print(f"\t{f'{ran_now}/{total_queries}':>9}  {_fmt_dur(elapsed_now):>10}  "
              f"{_fmt_dur(avg):>10}  {_fmt_dur(eta):>10}  {len(discarded):>7}", flush=True)

    if batch_index_offset == 0:   # header once, before the first row
        print(f"\t{'done':>9}  {'elapsed':>10}  {'avg/q':>10}  {'ETA':>10}  "
              f"{'killed':>7}", flush=True)
    t_wall = time.perf_counter()
    done = 0
    last_print = t_wall
    if items:
        if logger is not None:
            logger.event("batch_start", kind=kind,
                         batch_index=batch_index_offset, n_parts=len(items))
        with ThreadPoolExecutor(max_workers=min(workers, len(items))) as pool:
            futs = [pool.submit(_run_one, it) for it in items]
            # Drive with as_completed so we can throttle-print live progress every
            # _PROGRESS_PRINT_INTERVAL_S seconds (the pool would otherwise run the
            # whole pass silently in one blocking call). The final row always prints.
            for fut in as_completed(futs):
                fut.result()   # propagate a non-timeout error (e.g. spill)
                done += 1
                now = time.perf_counter()
                if now - last_print >= _PROGRESS_PRINT_INTERVAL_S:
                    _row(start_ran + done, start_elapsed + (now - t_wall))
                    last_print = now
        if logger is not None:
            logger.event("batch_end", kind=kind,
                         batch_index=batch_index_offset, n_parts=len(items))
    wall = time.perf_counter() - t_wall
    ran = start_ran + len(items)
    elapsed = start_elapsed + wall
    _row(ran, elapsed)   # final row always prints, so completion shows immediately
    if not results:
        return None, ran, elapsed, per_q, discarded
    dfs = [results[i] for i in sorted(results)]
    combined = _pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]
    return combined, ran, elapsed, per_q, discarded


def run_passes(conn, prefix, chunks, sql_params, logger=None,
               top_k=None, top_p=None, order_by=None,
               param_keys=None, param_combos=None,
               original_path=None, large_path=None, threads=None, memory_limit=None):
    """See the module docstring. Returns the result ``pandas.DataFrame``.

    ``conn`` is the SMALL-SAMPLE connection. The sweep runs there first (with the
    after-first-batch pause), then escalates through the optional LARGER sample
    (``large_path``, sf>=100) and finally the FULL data (``original_path``),
    asking ``[Y/N]`` — with a mat+loop estimate — before each escalation. The
    larger-sample and full passes run without a mid-pass pause. top_k trims only
    the first (small) pass; top_p trims every pass. Each escalation is estimated
    from the previous tier (small->large, then large->full)."""
    trimming_requested = top_k is not None or top_p is not None
    order_cols = None
    top_p_pairs = None
    if trimming_requested:
        if order_by is None:
            raise ValueError(
                "duckloop: top_k / top_p require order_by — pass "
                "order_by=[(column, 'asc'|'desc'), ...]."
            )
        order_cols = _normalize_order_by(order_by)
    elif order_by is not None:
        order_cols = _normalize_order_by(order_by)

    if top_k is not None:
        top_k = float(top_k)
        if not (0 <= top_k < 1):
            raise ValueError(
                f"duckloop: top_k is a ratio in [0, 1), got {top_k!r}."
            )
    if top_p is not None:
        top_p_pairs = _normalize_top_p(top_p, order_cols)

    parts = [p for chunk in chunks for p in chunk]
    n_queries = len(parts)
    indexed = _index_chunks(chunks)
    # wrap_pool: dynamic per-query timeout for the pooled small pass (keeps it
    # within _SMALL_PASS_LIMIT). Mirrors what _run_pool computes; reused for the
    # discard sentinel and the escalation estimate.
    per_q_timeout = _per_query_timeout(n_queries)
    # top_k row target, computed ONCE from the sample result size (n_queries).
    m = _topk_m(top_k, n_queries) if top_k is not None else None

    if logger is not None:
        logger.event("loop_start")

    to_close = []
    try:
        sample_path = _database_path(conn)

        # ---- 1. materialize the prefix on the sample ----
        # wrap_pool: when there is reuse to amortize (n_queries > 1), build the
        # prefix as a REGULAR table in the (read-write) sample connection (column
        # stats -> filter-then-join, not the TEMP table's fan-out) and run parts
        # via a worker pool with a per-query timeout. A single-query pass keeps the
        # original inline-on-conn path (no materialization, no pool, no timeout).
        use_pool = n_queries > 1
        if use_pool:
            eff_sample, mat_dur = _materialize_pool(
                conn, prefix, where="estimation")
            _run = _run_pool
        else:
            eff_sample, mat_dur = _materialize_and_report(
                conn, prefix, where="estimation", n_queries=n_queries)
            def _run(*a, **k):   # inline path: same 5-tuple contract, no discards
                c, r, e, pq = _run_batches(*a, **k)
                return c, r, e, pq, []
        sample_conn = conn
        print("\nEstimating the sweep on a sample...", flush=True)

        # ---- 2. run the FIRST batch (8 queries) on the sample ----
        discarded = []
        combined, ran, elapsed, per_q, disc0 = _run(
            sample_conn, eff_sample, indexed[:1], sql_params,
            total_queries=n_queries, logger=logger, kind="sample",
        )
        discarded += disc0

        # ---- all first-batch queries killed: combined is None ---------------
        # Every query in the first sample batch hit the per-query timeout, so
        # the pool returned no rows (_run_pool short-circuits to None). There is
        # nothing to finalize or escalate, and the remaining batches share the
        # same shape so they would be killed too. Explain WHY -- so this reads as
        # "too expensive", not "0 matches" -- name the killed candidates in the
        # usual style, and return an empty frame instead of crashing downstream
        # in _finalize on None.columns.
        if combined is None:
            n_killed = len(discarded)
            print(flush=True)
            print(
                f"All {ran} queries in the first sample batch were killed for "
                f"exceeding the {per_q_timeout:.3g}s per-query limit -- too "
                f"expensive to estimate even on the sample, so no results can be "
                f"produced. Stop.",
                flush=True,
            )
            idx = sorted(discarded)
            if param_combos is not None:
                killed = [param_combos[i] for i in idx if i < len(param_combos)]
                schema = ", ".join(map(str, param_keys)) if param_keys else ""
                head = f"({schema})"
                rows = killed
                cols = list(param_keys) if param_keys else None
            else:
                killed = idx
                head = "query indices"
                rows = [(i,) for i in idx]
                cols = ["query_index"]
            print(f"{head}: {killed[:_DISCARD_PREVIEW]}", flush=True)
            if n_killed > _DISCARD_PREVIEW:
                dumped_d = _dump_discarded(rows, cols, None)
                where = (f"the full list of {n_killed} discarded candidates "
                         f"is stored in {dumped_d.path} "
                         f"(~{dumped_d.tokens} tokens, {dumped_d.lines} lines)" if dumped_d
                         else f"({n_killed - _DISCARD_PREVIEW} more, not shown)")
                print(f"... and {n_killed - _DISCARD_PREVIEW} more; {where}",
                      flush=True)
            return _pd.DataFrame()

        # ---- INTERACTION 1: pause after the first batch (if more remain) ----
        rest = indexed[1:]
        if rest:
            print(flush=True)  # separator: streaming table -> results block
            _print_results_capped(
                f"Estimated results for the first batch "
                f"({ran} of {n_queries} queries)",
                _finalize(combined, order_cols, param_keys, param_combos),
            )
            avg = elapsed / ran if ran else 0.0
            eta = max(n_queries - ran, 0) * avg
            proceed = _ask_proceed(
                f"Finishing the remaining {n_queries - ran} queries on the sample "
                f"is estimated at ~{_fmt_dur(eta)} (see the ETA column above). "
                f"Proceed with the rest of the estimation pass? [Y/N]: "
            )
            if not proceed:
                print(
                    "Stopping after the first batch; its estimated results "
                    "(shown above) are returned.",
                    flush=True,
                )
                return _finalize(combined, order_cols, param_keys, param_combos)
            # ---- run the remaining batches on the sample ----
            print(flush=True)  # separator: prompt -> resumed streaming table
            df_rest, ran, elapsed, per_q_rest, disc1 = _run(
                sample_conn, eff_sample, rest, sql_params,
                total_queries=n_queries, logger=logger, kind="sample",
                start_ran=ran, start_elapsed=elapsed, batch_index_offset=1,
            )
            per_q.update(per_q_rest)
            discarded += disc1
            if df_rest is not None:
                combined = _pd.concat([combined, df_rest], ignore_index=True)

        # ---- the sample pass is complete: ALWAYS show all sample results ----
        # These are post-processed by order_by but NEVER trimmed — the caller
        # sees everything before deciding, and this is exactly what is returned
        # if they decline the full-data pass.
        sample_results = _finalize(combined, order_cols, param_keys, param_combos)
        print(flush=True)  # separator: streaming table -> results block
        if _print_results_capped(
            f"Estimated results for all {n_queries} queries",
            sample_results,
        ):
            dumped = _dump_full_result(sample_results)
            if dumped:
                print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)

        # wrap_pool: name the candidates discarded by the per-query timeout, as a
        # one-line "(schema): [combo, ...]" list matching how they were passed to
        # loop (the low-NDV dimension-key blow-ups, not scored on the sample).
        if discarded:
            idx = sorted(discarded)
            n_killed = len(idx)
            if param_combos is not None:
                killed = [param_combos[i] for i in idx if i < len(param_combos)]
                schema = ", ".join(map(str, param_keys)) if param_keys else ""
                head = f"({schema})"
                rows = killed
                cols = list(param_keys) if param_keys else None
            else:
                killed = idx
                head = "query indices"
                rows = [(i,) for i in idx]
                cols = ["query_index"]
            print(flush=True)
            print(f"The following candidates were discarded for running longer "
                  f"than {per_q_timeout:.3g}s:", flush=True)
            # Show only the first _DISCARD_PREVIEW; dump the FULL list to a CSV
            # when there are more.
            print(f"{head}: {killed[:_DISCARD_PREVIEW]}", flush=True)
            if n_killed > _DISCARD_PREVIEW:
                dumped_d = _dump_discarded(rows, cols, dumped.path if dumped else None)
                where = (f"the full list of {n_killed} discarded candidates "
                         f"is stored in {dumped_d.path} "
                         f"(~{dumped_d.tokens} tokens, {dumped_d.lines} lines)" if dumped_d
                         else f"({n_killed - _DISCARD_PREVIEW} more, not shown)")
                print(f"... and {n_killed - _DISCARD_PREVIEW} more; {where}",
                      flush=True)

        # In-memory connection: there is no full database to escalate to.
        if not original_path:
            print(
                "This connection is in-memory; there is no full database to run "
                "on. The estimated results (shown above) are returned.",
                flush=True,
            )
            return sample_results

        # ---- survivors after pass 1 (small sample): top_k INTERSECT top_p ----
        # These are the queries that WOULD run on the next tier. The estimated
        # results shown / returned above stay untrimmed.
        # wrap_pool: discarded (timed-out) queries have no result row, so trimming
        # operates on the COMPLETED set; discarded candidates never escalate.
        completed = [i for i in range(n_queries) if i not in set(discarded)]
        if trimming_requested and _one_row_per_query(combined, len(completed)):
            ranked = _rank(combined, order_cols)
            selected = _selected_indices(ranked, order_cols, m, top_p_pairs)
            survivors = [i for i in ranked[_QIDX].tolist() if i in selected]
            trimmed = True
        else:
            survivors = completed
            trimmed = False

        if not survivors:
            print(
                "\nNo query survived trimming (top_k / top_p); nothing to "
                "escalate.",
                flush=True,
            )
            return combined.iloc[0:0].drop(columns=[_QIDX]).reset_index(drop=True)

        # ---- 2. the ONE escalation tier ----
        # sf<100: escalate small -> full. sf>=100: escalate small -> the LARGER
        # SAMPLE and STOP — con.loop never runs on the full data. (A candidate
        # that holds on the larger sample is trusted; a genuine full-data check,
        # if ever needed, is done with con.execute, which still reaches full.)
        small_sidecar = _sidecar_for(sample_path)
        if large_path:
            tier = {"path": str(large_path), "is_full": False,
                    "sidecar": _sidecar_for(str(large_path)),
                    "where": "larger sample", "target": "a larger sample"}
        else:
            tier = {"path": str(original_path), "is_full": True,
                    "sidecar": small_sidecar, "where": "full data",
                    "target": "the full data"}

        n_run = len(survivors)
        n_desc = _survivor_desc(trimmed, top_k, top_p, n_run)
        tier_name = Path(tier["path"]).name
        target = tier["target"]
        # Only the full data is named; a larger sample is anonymous (like the
        # small sample), so the agent never sees a sample db filename.
        named = f"{target} {tier_name}" if tier["is_full"] else target
        # Every tier must run in memory; disable spilling so a query that would
        # spill fails fast (caught below) instead of writing to disk.
        tier_conn = _open_full_connection(
            tier["path"], threads, memory_limit, forbid_spill=True)
        to_close.append(tier_conn)

        # ---- INTERACTION: estimate the tier from the small sample, then ask ----
        sizes = _tier_sizes(small_sidecar, tier["sidecar"], tier["is_full"])
        # wrap_pool: the pool's per-query times are wall-clock UNDER concurrency;
        # normalize to a wall-time-SHARE basis (like wrap's batch_dur/8) before
        # projecting to the (serially-batched) tier — divide by the achieved
        # parallelism = total query work (incl. discarded caps) / makespan.
        per_q_est = per_q
        if use_pool and elapsed > 0:
            work = sum(per_q.values()) + len(discarded) * per_q_timeout
            factor = work / elapsed
            if factor > 1:
                per_q_est = {i: t / factor for i, t in per_q.items()}
        est_total, est_mat, est_query, mat_spill, query_spill = _estimate_loop_between(
            sample_conn, tier_conn, parts, survivors, per_q_est, prefix, mat_dur, sizes,
        )
        # Cross-sample stddev of the TOP-1 query's result — shown on the
        # small-sample pass only, immediately before the escalation prompt. The
        # top-1 is the highest-ranked query when order_by is given, else the first
        # query present. Its primary value is reused from `combined`; the SAME
        # query is run on each replica by INLINING the prefix (WITH-CTE) into the
        # top-1 part — one self-contained read-only query per replica, run in
        # parallel (budget split across replicas). No pre-materialization; no held
        # connections. Best-effort: never fatal.
        try:
            _qids = combined[_QIDX]
            if order_cols:
                _ranked_s = _rank(combined, order_cols)
                _top1 = (int(_ranked_s[_QIDX].iloc[0])
                         if _ranked_s is not None and not _ranked_s.empty
                         else int(_qids.min()))
            else:
                _top1 = int(_qids.min())
            _primary_top1 = (combined[combined[_QIDX] == _top1]
                             .drop(columns=[_QIDX]).reset_index(drop=True))
            # Skip the replicas entirely if the top-1 result has no numeric output
            # column — there would be nothing to take a stddev over. `_primary_top1`
            # is `combined` minus `_QIDX`, i.e. exactly the query's OUTPUT columns;
            # the loop-parameter (candidate-tracker) columns are added only later in
            # `_finalize`, so they are correctly absent here and never mistaken for a
            # measure. A purely categorical/text result avoids re-running the top-1.
            if _stddev.numeric_columns(_primary_top1):
                _inlined = _stddev.inline_prefix(prefix, parts[_top1])
                _rep_dfs = _stddev.run_query_on_replicas(
                    _inlined, sql_params, memory_limit=memory_limit, threads=threads)
                _line = _stddev.format_line(
                    "the top-1 query", [_primary_top1] + _rep_dfs,
                    ordered=_stddev.is_ordered(parts[_top1]))
                if _line:
                    print("\n" + _line, flush=True)
        except Exception:
            pass

        spill_note = " (possible disk spill)"
        proceed = _ask_proceed(
            f"Running {n_desc} on {named} is estimated at "
            f"{_fmt_est(est_total)} (materialization {_fmt_est(est_mat)}"
            f"{spill_note if mat_spill else ''}, "
            f"query execution {_fmt_est(est_query)}"
            f"{spill_note if query_spill else ''}). "
            f"Proceed to {target}? [Y/N]: "
        )
        if not proceed:
            print(
                f"Not proceeding to {target}; the results shown above are "
                f"returned.",
                flush=True,
            )
            return sample_results

        # ---- run the pass on this (terminal) tier, then final top_k / top_p ----
        print(f"\nRunning {n_desc} on {named}...", flush=True)
        try:
            # wrap_pool: the pool + per-query timeout is the SMALL-sample pass
            # only. The larger/full tier keeps wrap's TEMP + fused-batch path (no
            # pool, no timeout) so every survivor is scored to completion.
            combined_tier, per_q_tier, mat_tier = _run_survivor_batches(
                tier_conn, prefix, survivors, parts, sql_params, logger=logger,
                kind=("full" if tier["is_full"] else "large"),
                where=tier["where"], progress=tier["is_full"],
            )
        except Exception as e:
            if _is_spill_error(e):
                where = "the full data" if tier["is_full"] else "the larger sample"
                print(f"\n{_spill_msg(where)}", flush=True)
                return sample_results
            raise
        if trimmed and _one_row_per_query(combined_tier, n_run):
            ranked_final = _rank(combined_tier, order_cols)
            final_sel = _selected_indices(ranked_final, order_cols, m, top_p_pairs)
            result = ranked_final[ranked_final[_QIDX].isin(final_sel)].reset_index(drop=True)
            tracker = _candidate_tracker(result[_QIDX].tolist(), param_keys, param_combos)
            result = result.drop(columns=[_QIDX]).reset_index(drop=True)
            if tracker is not None:
                result = _pd.concat([tracker, result], axis=1)
        else:
            result = _finalize(combined_tier, order_cols, param_keys, param_combos)
        print(flush=True)
        where_label = (f"the full data {tier_name}" if tier["is_full"]
                       else "a larger sample")
        n_batches_tier = len(_index_survivors(survivors, parts))
        if _print_results_capped(
            f"Results over {where_label} ({len(result)} rows returned)"
            if len(result) <= _ROW_DISPLAY_CAP
            else f"Results over {where_label}",
            result,
        ):
            dumped = _dump_full_result(result)
            if dumped:
                print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)
        # Cross-sample stddev on the LARGER sample (sf>=100 terminal tier only).
        # Re-rank the large-tier results to pick the large top-1, reuse its primary
        # large rows, and run the inlined top-1 on the staged larger-sample replicas.
        # Shown before returning (no further prompt for an sf>=100 loop). No-op on the
        # full tier or when no large replicas are staged; never fatal.
        if not tier["is_full"]:
            try:
                _lqids = combined_tier[_QIDX]
                if order_cols:
                    _lranked = _rank(combined_tier, order_cols)
                    _ltop1 = (int(_lranked[_QIDX].iloc[0])
                              if _lranked is not None and not _lranked.empty
                              else int(_lqids.min()))
                else:
                    _ltop1 = int(_lqids.min())
                _lprimary = (combined_tier[combined_tier[_QIDX] == _ltop1]
                             .drop(columns=[_QIDX]).reset_index(drop=True))
                # Same numeric-output gate as the small pass: no numeric column ->
                # skip the larger-sample replicas. `_lprimary` is `combined_tier`
                # minus `_QIDX` (query output columns only; no candidate-tracker
                # columns), so the check sees exactly the measures.
                if _stddev.numeric_columns(_lprimary):
                    _linlined = _stddev.inline_prefix(prefix, parts[_ltop1])
                    _lrep = _stddev.run_query_on_replicas(
                        _linlined, sql_params, memory_limit=memory_limit, threads=threads,
                        env=_stddev._LARGE_REPLICAS_ENV)
                    _lline = _stddev.format_line(
                        "the top-1 query", [_lprimary] + _lrep,
                        ordered=_stddev.is_ordered(parts[_ltop1]), sample_word="larger")
                    if _lline:
                        print("\n" + _lline, flush=True)
            except Exception:
                pass
        return result
    except Exception as e:
        # A spill anywhere in the SMALL-sample pass (materialization / batches on
        # ``conn``) lands here — the tier passes catch their own spills above.
        if _is_spill_error(e):
            print(f"\n{_spill_msg('the small sample')}", flush=True)
            return _pd.DataFrame()
        raise
    finally:
        for c in to_close:
            with contextlib.suppress(Exception):
                c.close()
        if logger is not None:
            logger.event("loop_end")


# ── single-query interactive execute (con.execute / raw API) ─────────────────

def run_exec(sample_conn, query, parameters=None, *, original_path=None,
             large_path=None, threads=None, memory_limit=None, logger=None):
    """Interactive single-query execute for the wrap variant's raw API.

    Runs ``query`` on the SAMPLE first, then escalates through the (optional,
    sf>=100) LARGER sample and finally the FULL data, showing each tier's result
    and asking ``[Y/N]`` — with a next-tier time estimate — before every
    escalation. Small->large is estimated from the small sample; large->full
    from the large sample (each ``ts·Ef/Es``). Returns the rows of the last tier
    the caller accepted (sample rows on the first decline, or for a
    non-interactive stdin). A statement with no result set (e.g. DDL) runs on the
    sample and is returned without any prompt. Returns an ``_ExecResult``."""
    # autofix (before any execution): repair DuckDB keyword-as-bare-alias parser
    # errors in the query once; the fixed string flows to the larger/full tiers.
    query, _af_tokens, _af_ok = _materialize.autofix_sql(sample_conn, query)
    if _af_tokens:
        print(_materialize.autofix_log_line(_af_tokens, _af_ok, running="query"),
              flush=True)
    sample_path = _database_path(sample_conn)

    # Launch the cross-sample stddev queries on the replica small samples NOW, in
    # background threads, so they OVERLAP the primary's small-sample execution
    # below — exactly as con.loop overlaps replica prefix materialization with the
    # primary's. Budget split across the replicas; joined + shown just before the
    # first proceed prompt; closed on every return path. No-op without replicas.
    _repl = _stddev.ReplicaExecRunner(query, parameters, memory_limit, threads)

    if logger is not None:
        logger.event("exec_start", kind="sample")
    t0 = time.perf_counter()
    try:
        cur = (sample_conn.execute(query, parameters) if parameters is not None
               else sample_conn.execute(query))
        has_result = getattr(sample_conn, "description", None) is not None
        if not has_result:
            # Non-query statement (DDL/DML): it ran on the sample; nothing to show.
            _repl.close()
            if logger is not None:
                logger.event("exec_end", kind="sample")
            return _ExecResult(None)
        sample_df = cur.df()
    except Exception as e:
        _repl.close()
        if _is_spill_error(e):
            print(f"\n{_spill_msg('the small sample')}", flush=True)
            return _ExecResult(None)
        raise
    dur = time.perf_counter() - t0
    if logger is not None:
        logger.event("exec_end", kind="sample")

    print(flush=True)  # separator before the estimated results
    # Cap the on-screen rows and, when the result exceeds the cap, also spill the
    # FULL result to a CSV (the same treatment con.loop applies) so a large
    # single-query result is never blind-truncated by the caller's tool-output
    # budget. The returned result is unaffected (callers still get every row).
    if _print_results_capped("Estimated query results (estimated on a sample)", sample_df):
        dumped = _dump_full_result(sample_df)
        if dumped:
            print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)

    # Escalation chain after the sample: the larger sample (sf>=100), then full.
    small_sidecar = _sidecar_for(sample_path)
    tiers = []
    if large_path and original_path:
        tiers.append({"path": str(large_path), "is_full": False,
                      "sidecar": _sidecar_for(str(large_path))})
    if original_path:
        prev_sc = tiers[-1]["sidecar"] if tiers else small_sidecar
        tiers.append({"path": str(original_path), "is_full": True,
                      "sidecar": prev_sc})

    if not tiers:
        _repl.close()
        print(
            "This connection is in-memory; there is no full database to run on. "
            "The estimated result (shown above) is returned.",
            flush=True,
        )
        return _ExecResult(sample_df)

    # Cross-sample stddev of THIS query's result — shown ONCE, on the small-sample
    # pass only, immediately before the first proceed prompt. The replica queries
    # were launched up front (ReplicaExecRunner) and ran in PARALLEL with the
    # primary's small-sample execution above; here we just join them. Best-effort:
    # a no-op if no replicas are configured, and never fatal.
    try:
        _rep_dfs = _repl.results()
        _line = _stddev.format_line(
            "this query", [sample_df] + _rep_dfs, ordered=_stddev.is_ordered(query))
        if _line:
            print("\n" + _line, flush=True)
    except Exception:
        _repl.close()

    to_close = []
    try:
        prev_conn, prev_ts, prev_df = sample_conn, dur, sample_df
        prev_sidecar, prev_name = small_sidecar, "the estimation"
        for tier in tiers:
            # Every tier (larger sample AND full data) must run in memory;
            # spilling is disallowed, so a spilling query fails fast (caught below).
            tier_conn = _open_full_connection(
                tier["path"], threads, memory_limit, forbid_spill=True)
            to_close.append(tier_conn)
            tier_name = Path(tier["path"]).name
            target = "the full data" if tier["is_full"] else "a larger sample"
            # Only the full data is named; a larger sample stays anonymous.
            named = f"{target} {tier_name}" if tier["is_full"] else target
            sizes = _tier_sizes(prev_sidecar, tier["sidecar"], tier["is_full"])
            est, est_spill = _estimate_exec_between(
                prev_conn, tier_conn, query, prev_ts, sizes)
            proceed = _ask_proceed(
                f"Elapsed on {prev_name}: {_fmt_dur(prev_ts)}. Estimated time on "
                f"{named}: {_fmt_est(est)}"
                f"{' (possible disk spill)' if est_spill else ''}. "
                f"Proceed to run this query on {target}? [Y/N]: "
            )
            if not proceed:
                print(
                    f"Not proceeding to {target}; the results shown above are "
                    f"returned.",
                    flush=True,
                )
                return _ExecResult(prev_df)
            # LARGER tier only: launch the large-replica stddev queries NOW — after
            # the agent escalated (lazy: nothing runs if declined) and just before
            # the primary large execute below, so the 4 large replicas run IN
            # PARALLEL with the primary large sample (the exact analog of the small
            # pass, where the 4 small replicas overlap the primary small execute).
            _ltier_repl = (_stddev.ReplicaExecRunner(
                query, parameters, memory_limit, threads,
                env=_stddev._LARGE_REPLICAS_ENV) if not tier["is_full"] else None)
            kind = "full" if tier["is_full"] else "large"
            if logger is not None:
                logger.event("exec_start", kind=kind)
            ctx = _progress_bar(tier_conn) if tier["is_full"] else contextlib.nullcontext()
            try:
                with ctx:
                    t1 = time.perf_counter()
                    tier_df = ((tier_conn.execute(query, parameters) if parameters is not None
                                else tier_conn.execute(query)).df())
                    tier_dur = time.perf_counter() - t1
            except Exception as e:
                if _ltier_repl is not None:
                    _ltier_repl.close()
                if _is_spill_error(e):
                    where = "the full data" if tier["is_full"] else "the larger sample"
                    print(f"\n{_spill_msg(where)}", flush=True)
                    return _ExecResult(prev_df)
                raise
            if logger is not None:
                logger.event("exec_end", kind=kind)
            print(flush=True)
            if tier["is_full"]:
                # Final tier: the real full-data result. Print its elapsed here
                # (there is no following prompt to report it). Cap + CSV-dump as
                # for con.loop; drop the row count from the title when capped since
                # _print_results_capped already reports "first N of M rows".
                if _print_results_capped(
                    f"Query results on the full data {tier_name} "
                    f"({len(tier_df)} rows)"
                    if len(tier_df) <= _ROW_DISPLAY_CAP
                    else f"Query results on the full data {tier_name}",
                    tier_df):
                    dumped = _dump_full_result(tier_df)
                    if dumped:
                        print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)
                print(f"Elapsed on {target}: {_fmt_dur(tier_dur)}.", flush=True)
                next_prev_name = target
            else:
                # A larger sample is another ESTIMATION tier — present it exactly
                # like the small-sample estimate (same header), and its elapsed is
                # reported by the NEXT prompt (avoids a duplicate line). Cap + CSV
                # dump as for con.loop.
                if _print_results_capped(
                    "Estimated query results (estimated on a larger sample)",
                    tier_df):
                    dumped = _dump_full_result(tier_df)
                    if dumped:
                        print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)
                # Cross-sample stddev on the LARGER sample — before the large->full
                # prompt. The 4 large-replica queries were launched just above and
                # ran IN PARALLEL with the primary large execute (analog of the small
                # pass); here we join them. Primary large result reused (tier_df).
                # No-op if no large replicas; never fatal.
                try:
                    _lrep = _ltier_repl.results()
                    _lline = _stddev.format_line(
                        "this query", [tier_df] + _lrep,
                        ordered=_stddev.is_ordered(query), sample_word="larger")
                    if _lline:
                        print("\n" + _lline, flush=True)
                except Exception:
                    if _ltier_repl is not None:
                        _ltier_repl.close()
                next_prev_name = "the estimation on the larger sample"
            prev_conn, prev_ts, prev_df = tier_conn, tier_dur, tier_df
            prev_sidecar, prev_name = tier["sidecar"], next_prev_name
        return _ExecResult(prev_df)
    finally:
        for c in to_close:
            with contextlib.suppress(Exception):
                c.close()
