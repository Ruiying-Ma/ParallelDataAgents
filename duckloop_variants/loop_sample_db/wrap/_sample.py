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
import os
import re
import time
from pathlib import Path

import duckdb
import pandas as _pd

from . import _chunker, _materialize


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


# A ``WITH name AS ( body )`` prefix — the only prefix shape that truly
# materializes (mirrors ``_materialize``'s own pattern; kept local so this
# module does not depend on ``_materialize``'s private internals, only its
# public ``materialize_prefix``).
_PREFIX_CTE_RE = re.compile(
    r"^\s*WITH\s+(\w+)\s+AS\s*\(\s*([\s\S]*)\s*\)\s*$",
    re.IGNORECASE,
)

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
    estimated (in-memory / metadata unavailable)."""
    if not original_path:
        return None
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
    try:
        sample_sizes, full_sizes = _table_sizes_for_estimate(conn, original_path)
    except Exception:
        return None, None, None

    est_mat = 0.0
    extra_ratios = {}
    m = _PREFIX_CTE_RE.match(prefix) if prefix else None
    if m:
        name, body = m.group(1), m.group(2).strip()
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
_ROW_DISPLAY_CAP = 100


def _print_results_capped(title, df, cap=_ROW_DISPLAY_CAP):
    """Like ``_print_results`` but shows at most ``cap`` rows. When ``df`` has
    more, print only the first ``cap`` (the top-ranked, since ``df`` is already
    ordered) and say so in the header, keeping the display within the output
    budget. Column values are never truncated."""
    total = len(df)
    if total > cap:
        print(f"{title} (showing first {cap} of {total} rows):", flush=True)
        df = df.head(cap)
    else:
        print(f"{title}:", flush=True)
    print(df.to_string(index=False, max_rows=None, max_colwidth=None), flush=True)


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


def _open_full_connection(original_path, threads, memory_limit):
    """Open a read-only connection to the ORIGINAL (full) database for the
    confirmation pass, mirroring ``threads`` / ``memory_limit`` so its timings
    are comparable to the sample loop's. The full data is only ever read, so
    this connection is always read-only regardless of the mode the caller chose
    for its (sample-backed) connection."""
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
    _set_progress_bar(con, False)
    return con


# ── batched execution ───────────────────────────────────────────────────────

def _wrap(idx, part):
    """Tag a query's rows with its index so a batch's ``UNION ALL`` stays
    attributable to the query that produced each row."""
    return f"SELECT {idx} AS {_QIDX}, _dl.* FROM (\n{part}\n) AS _dl"


def _run_batches(conn, eff_prefix, indexed_chunks, sql_params, *, total_queries,
                 logger, kind, start_ran=0, start_elapsed=0.0, batch_index_offset=0):
    """Run each chunk as one batched ``UNION ALL`` query (rows tagged with
    ``_QIDX``), timing each batch and printing a compact progress table — a
    header row (``done | elapsed | avg/q | ETA``) then one accumulating row
    per batch.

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
            # run after an interaction — then one row per batch.
            print(
                f"\t{'done':>9}  {'elapsed':>10}  {'avg/q':>10}  {'ETA':>10}",
                flush=True,
            )
        print(
            f"\t{f'{ran}/{total_queries}':>9}  {_fmt_dur(elapsed):>10}  "
            f"{_fmt_dur(avg):>10}  {_fmt_dur(eta):>10}",
            flush=True,
        )
    if not dfs:
        return None, ran, elapsed, per_q
    combined = _pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]
    return combined, ran, elapsed, per_q


def _prefix_is_cte(prefix):
    """True when ``prefix`` is a ``WITH name AS (...)`` CTE — the only case
    where materialization truly runs (a bare table name or a passthrough
    prefix materializes nothing)."""
    text = prefix.strip() if prefix else ""
    return bool(text) and _PREFIX_CTE_RE.match(prefix) is not None


def _materialize_and_report(conn, prefix, where):
    """Materialize ``prefix`` on ``conn`` for the ``where`` run (``"estimation"``
    or ``"full data"``) and return ``(eff_prefix, duration_s)``. When a CTE temp
    table is actually built, print the timed "Materializing prefix as a temp
    table <name> for the <where> run..." lines and return its build time; a
    non-CTE prefix materializes nothing, prints nothing, and returns ``0.0``."""
    if _prefix_is_cte(prefix):
        # Parse the name for the message before doing the work, so the header
        # prints at the *start* of materialization.
        name = _PREFIX_CTE_RE.match(prefix).group(1)
        print(
            f"Materializing prefix as a temp table {name} for the {where} run...",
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


def _finalize(combined, order_cols):
    """Drop the internal ``_QIDX`` tag and return the rows. When ``order_by``
    was given AND all its columns are present in the output, sort by it first
    (``_QIDX`` breaks ties) so an untrimmed / short-circuit / fallback return
    still honors ``order_by``. The columns may be ABSENT on the multi-row
    fallback (whose query schema can differ from the aggregate case) — then the
    rows are returned unsorted rather than raising."""
    if order_cols is not None:
        key_cols = [c for c, _ in order_cols]
        if all(c in combined.columns for c in key_cols):
            combined = _rank(combined, order_cols)
    return combined.drop(columns=[_QIDX]).reset_index(drop=True)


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

def run_passes(conn, prefix, chunks, sql_params, logger=None,
               top_k=None, top_p=None, order_by=None,
               original_path=None, threads=None, memory_limit=None):
    """See the module docstring. Returns the result ``pandas.DataFrame``.

    ``conn`` is the SAMPLE connection (the caller's connection, transparently
    backed by the sample). ``original_path`` is the full database's path,
    retained by the connection, and is opened read-only for the confirmation
    pass; ``threads`` / ``memory_limit`` mirror the caller's settings onto that
    full connection."""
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
    # top_k row target, computed ONCE from the sample result size (n_queries).
    m = _topk_m(top_k, n_queries) if top_k is not None else None

    if logger is not None:
        logger.event("loop_start")

    full_conn = None
    try:
        sample_path = _database_path(conn)
        sample_name = Path(sample_path).name if sample_path else "sample"

        # ---- 1. materialize the prefix on the sample ----
        eff_sample, mat_dur = _materialize_and_report(conn, prefix, where="estimation")
        print("\nEstimating the sweep on a sample...", flush=True)

        # ---- 2. run the FIRST batch on the sample ----
        combined, ran, elapsed, per_q = _run_batches(
            conn, eff_sample, indexed[:1], sql_params,
            total_queries=n_queries, logger=logger, kind="sample",
        )

        # ---- INTERACTION 1: pause after the first batch (if more remain) ----
        rest = indexed[1:]
        if rest:
            print(flush=True)  # separator: streaming table -> results block
            _print_results_capped(
                f"Estimated results for the first batch "
                f"({ran} of {n_queries} queries)",
                _finalize(combined, order_cols),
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
                return _finalize(combined, order_cols)
            # ---- run the remaining batches on the sample ----
            print(flush=True)  # separator: prompt -> resumed streaming table
            df_rest, ran, elapsed, per_q_rest = _run_batches(
                conn, eff_sample, rest, sql_params,
                total_queries=n_queries, logger=logger, kind="sample",
                start_ran=ran, start_elapsed=elapsed, batch_index_offset=1,
            )
            per_q.update(per_q_rest)
            if df_rest is not None:
                combined = _pd.concat([combined, df_rest], ignore_index=True)

        # ---- the sample pass is complete: ALWAYS show all sample results ----
        # These are post-processed by order_by but NEVER trimmed — the caller
        # sees everything before deciding, and this is exactly what is returned
        # if they decline the full-data pass.
        sample_results = _finalize(combined, order_cols)
        print(flush=True)  # separator: streaming table -> results block
        _print_results_capped(
            f"Estimated results for all {n_queries} queries",
            sample_results,
        )

        # In-memory connection: there is no full database to escalate to.
        if not original_path:
            print(
                "This connection is in-memory; there is no full database to run "
                "on. The estimated results (shown above) are returned.",
                flush=True,
            )
            return sample_results

        # ---- decide which queries WOULD run on the full data ----
        # Survivors if trimming was requested (and one-row-per-query holds), else
        # ALL queries. This only picks the full-pass set; the estimated results
        # shown / returned above stay untrimmed.
        if trimming_requested and _one_row_per_query(combined, n_queries):
            ranked = _rank(combined, order_cols)
            selected = _selected_indices(ranked, order_cols, m, top_p_pairs)
            survivor_idx = [i for i in ranked[_QIDX].tolist() if i in selected]
            trimmed_full = True
        else:
            survivor_idx = list(range(n_queries))
            trimmed_full = False

        # ---- INTERACTION 2: pause before the full-data pass ----
        full_name = Path(original_path).name
        n_full = len(survivor_idx)

        # Trimming left no survivors -> nothing would run on the full data. Don't
        # estimate or prompt; just return an empty result.
        if not survivor_idx:
            print(
                "\nNo query survived trimming (top_k / top_p); nothing to "
                "run on the full data.",
                flush=True,
            )
            return combined.iloc[0:0].drop(columns=[_QIDX]).reset_index(drop=True)

        if trimmed_full:
            # Name the surviving set by the trimming knob(s) that produced it —
            # top_k and/or top_p — with the absolute survivor count in parens.
            labels, values = [], []
            if top_k is not None:
                labels.append("top_k"); values.append(f"{top_k:g}")
            if top_p is not None:
                labels.append("top_p"); values.append(f"{top_p}")
            n_desc = f"the {'/'.join(labels)}={'/'.join(values)} ({n_full}) queries"
        else:
            n_desc = f"all {n_full} queries"
        est_total, est_mat, est_query = _estimate_loop(
            conn, parts, survivor_idx, per_q, prefix, mat_dur, original_path
        )
        proceed = _ask_proceed(
            f"Running {n_desc} on the full data {full_name} is estimated at "
            f"{_fmt_est(est_total)} (materialization {_fmt_est(est_mat)}, "
            f"query execution {_fmt_est(est_query)}). "
            f"Proceed to the full-data pass? [Y/N]: "
        )
        if not proceed:
            print(
                f"Not proceeding to the full data; the {n_queries} estimated "
                f"results (shown above) are returned.",
                flush=True,
            )
            return sample_results

        # ---- 3. full-data pass over the selected queries on a fresh conn ----
        candidate_parts = [(i, parts[i]) for i in survivor_idx]
        n_full = len(candidate_parts)
        print(f"\nRunning {n_desc} on the full data {full_name}...", flush=True)
        full_conn = _open_full_connection(original_path, threads, memory_limit)
        # Long single statement — show DuckDB's progress bar just for it.
        with _progress_bar(full_conn):
            eff_full, _ = _materialize_and_report(full_conn, prefix, where="full data")
        full_chunks = _index_chunks(
            _chunker.make_chunks([p for _, p in candidate_parts])
        )
        # Re-attach the ORIGINAL query indices so ranking ties stay stable.
        orig_iter = iter(i for i, _ in candidate_parts)
        full_indexed = [
            [(next(orig_iter), part) for _, part in chunk] for chunk in full_chunks
        ]
        combined_full, _, _, _ = _run_batches(
            full_conn, eff_full, full_indexed, sql_params,
            total_queries=n_full, logger=logger, kind="full",
        )

        # ---- post-process the full-data results ----
        if trimmed_full and _one_row_per_query(combined_full, n_full):
            # Apply the same trimming selection to the full-data results.
            ranked_full = _rank(combined_full, order_cols)
            final_sel = _selected_indices(ranked_full, order_cols, m, top_p_pairs)
            result = ranked_full[ranked_full[_QIDX].isin(final_sel)]
            result = result.drop(columns=[_QIDX]).reset_index(drop=True)
        else:
            # No trimming (or it no longer applies) — return all full-data rows,
            # ordered by order_by.
            result = _finalize(combined_full, order_cols)

        print(flush=True)  # separator: streaming table -> results block
        _print_results_capped(
            f"Results over the full data {full_name} ({len(result)} rows returned)"
            if len(result) <= _ROW_DISPLAY_CAP
            else f"Results over the full data {full_name}",
            result,
        )
        return result
    finally:
        if full_conn is not None:
            full_conn.close()
        if logger is not None:
            logger.event("loop_end")


# ── single-query interactive execute (con.execute / raw API) ─────────────────

def run_exec(sample_conn, query, parameters=None, *, original_path=None,
             threads=None, memory_limit=None, logger=None):
    """Interactive single-query execute for the wrap variant's raw API.

    Runs ``query`` on the SAMPLE connection first, shows the result and its
    elapsed time plus a (placeholder) full-data estimate, then asks whether to
    proceed on the full data. On yes, re-runs it on the full database and
    returns those rows; on no (or a non-interactive stdin), returns the sample
    rows. A statement with no result set (e.g. DDL) runs on the sample and is
    returned without any prompt. Returns an ``_ExecResult`` (``.df()`` /
    ``.fetchall()`` / ``.fetchone()`` / ...)."""
    sample_path = _database_path(sample_conn)
    sample_name = Path(sample_path).name if sample_path else "sample"

    if logger is not None:
        logger.event("exec_start", kind="sample")
    t0 = time.perf_counter()
    cur = (sample_conn.execute(query, parameters) if parameters is not None
           else sample_conn.execute(query))
    has_result = getattr(sample_conn, "description", None) is not None
    if not has_result:
        # Non-query statement (DDL/DML): it ran on the sample; nothing to show.
        if logger is not None:
            logger.event("exec_end", kind="sample")
        return _ExecResult(None)
    sample_df = cur.df()
    dur = time.perf_counter() - t0
    if logger is not None:
        logger.event("exec_end", kind="sample")

    print(flush=True)  # separator before the estimated results
    _print_results("Estimated query results (estimated on a sample)", sample_df)
    est_total = _estimate_exec(sample_conn, query, dur, original_path)
    proceed = _ask_proceed(
        f"Elapsed on the estimation: {_fmt_dur(dur)}. Estimated time on the full "
        f"data: {_fmt_est(est_total)}. Proceed to run this query on the full data? [Y/N]: "
    )
    if not proceed:
        print(
            "Not proceeding to the full data; the estimated result (shown above) "
            "is returned.",
            flush=True,
        )
        return _ExecResult(sample_df)

    if not original_path:
        print(
            "This connection is in-memory; there is no full database to run on. "
            "The estimated result (shown above) is returned.",
            flush=True,
        )
        return _ExecResult(sample_df)

    full_conn = _open_full_connection(original_path, threads, memory_limit)
    try:
        if logger is not None:
            logger.event("exec_start", kind="full")
        # Long single statement — show DuckDB's progress bar just for it.
        with _progress_bar(full_conn):
            t1 = time.perf_counter()
            full_df = ((full_conn.execute(query, parameters) if parameters is not None
                        else full_conn.execute(query)).df())
            dur_full = time.perf_counter() - t1
        if logger is not None:
            logger.event("exec_end", kind="full")
        full_name = Path(original_path).name
        print(flush=True)  # separator before the full-data results
        _print_results(
            f"Query results on the full data {full_name} ({len(full_df)} rows)",
            full_df,
        )
        print(f"Elapsed on the full data: {_fmt_dur(dur_full)}.", flush=True)
        return _ExecResult(full_df)
    finally:
        full_conn.close()
