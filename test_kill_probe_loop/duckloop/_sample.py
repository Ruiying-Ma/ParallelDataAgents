"""Sample-database runner with materialization, batching and trimming.

This variant combines all four levers in one ``run_passes``:

* **materialization** — the ``prefix`` is materialized as a TEMP table
  (``_materialize``) on whichever connection is running;
* **parallelism** — rendered queries are executed in ``UNION ALL`` batches
  (``_chunker`` groups them);
* **sampling** — the sweep runs over a *stratified sample database* built
  up front by ``_sample_db.build_sample_db`` (``<stem>.sample<suffix>``),
  never over the full data during the loop;
* **trimming** — with ``top_k`` and/or ``top_p`` the sweep keeps only the
  best-ranking queries and re-runs *those* over the full data.

Flow of one ``con.loop(...)`` call
----------------------------------

1. **Rewire to the sample.** Read the connected database's file path; if
   it is the original (not already a ``.sample`` file), derive its sample
   path and open a *separate* read-only connection to it (mirroring the
   original's ``threads`` / ``memory_limit`` so timings are comparable).
   The sample loop runs entirely on that connection; the original
   connection is used only for the final full-data pass — so each phase's
   TEMP prefix table is built from the right data with no cross-talk.

2. **Materialize + loop over the sample.** Materialize the prefix on the
   sample connection, then run the batched queries over it, timing each
   batch and printing accumulating progress (including the running
   per-query average and a within-pass ETA for the remaining batches).

3. **Trim (one row per query assumed).** Trimming assumes each query
   produces exactly one row. If that holds and ``top_k`` / ``top_p`` are
   set, rank the sample's one-row-per-query results by ``order_by`` and
   select the surviving queries (see ``top_k`` / ``top_p`` below). If it
   does *not* hold, trimming is unsupported: print that the returned rows
   are the sample's and return them.

4. **Full-data pass.** Re-run only the selected queries on the *original*
   connection (materializing the prefix from the full data), print
   accumulating progress, apply the same ``top_k`` / ``top_p`` selection
   to the full-data results, and return them.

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

import os
import re
import time
from pathlib import Path

import duckdb
import pandas as _pd

from . import _chunker, _materialize
from ._sample_db import sample_db_path


# Cooperative kill switch. A running sweep polls for this file between query
# batches (see ``_run_batches``) and aborts the moment it appears.
STOP_FILE = os.path.join(os.getcwd(), ".duckloop_stop")


# Parts within a chunk are fused with this fixed set operator.
_SEPARATOR = "\nUNION ALL\n"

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


def _setting(conn, name):
    try:
        return conn.execute(f"SELECT current_setting('{name}')").fetchone()[0]
    except Exception:
        return None


def _open_sample_connection(conn):
    """Open a read-only connection to the sample database that pairs with the
    original database ``conn`` is attached to, mirroring its ``threads`` /
    ``memory_limit`` so the sample loop runs under the same settings as the
    full pass. Returns ``(sample_conn, sample_path)``."""
    orig_path = _database_path(conn)
    if not orig_path:
        raise ValueError(
            "duckloop: this variant requires a file-backed database (open the "
            "connection on a .duckdb file), but the connection is in-memory."
        )
    sample_path = sample_db_path(orig_path)
    if not Path(sample_path).exists():
        # The sample database is built up front by the harness before the
        # agent runs; every original database is guaranteed to have one. A
        # missing sample here is an internal setup failure, not something the
        # agent should fix — do NOT instruct it to build one.
        raise RuntimeError(
            f"duckloop: internal error — the sample database {sample_path} "
            f"paired with {orig_path} is missing. It must be built up front "
            f"before the loop runs; this should not happen during a normal run."
        )
    sample_conn = duckdb.connect(str(sample_path), read_only=True)
    for setting in ("threads", "memory_limit"):
        val = _setting(conn, setting)
        if val is not None:
            try:
                sample_conn.execute(f"PRAGMA {setting}='{val}'")
            except Exception:
                pass
    return sample_conn, str(sample_path)


# ── batched execution ───────────────────────────────────────────────────────

def _wrap(idx, part):
    """Tag a query's rows with its index so a batch's ``UNION ALL`` stays
    attributable to the query that produced each row."""
    return f"SELECT {idx} AS {_QIDX}, _dl.* FROM (\n{part}\n) AS _dl"


def _run_batches(conn, eff_prefix, indexed_chunks, sql_params, *, total_queries,
                 logger, kind, db_name):
    """Run each chunk as one batched ``UNION ALL`` query (rows tagged with
    ``_QIDX``), timing each batch and printing a compact progress table — a
    header row (``done | elapsed | avg/q | ETA``) then one accumulating row
    per batch.

    ``indexed_chunks`` is a list of chunks, each a list of ``(index, part)``
    pairs. ``kind`` is ``"sample"`` or ``"full"`` (used for the log events).
    Returns the combined DataFrame carrying ``_QIDX`` plus the user
    columns."""
    dfs = []
    ran = 0
    elapsed = 0.0
    for batch_index, chunk in enumerate(indexed_chunks):
        # Cooperative kill switch
        if os.path.exists(STOP_FILE):
            try:
                os.remove(STOP_FILE)
            except OSError:
                pass
            print(
                f"\n[duckloop] stop file detected — aborting {kind} sweep at "
                f"{ran}/{total_queries} queries",
                flush=True,
            )
            raise KeyboardInterrupt(
                f"duckloop: sweep aborted via {STOP_FILE}"
            )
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

        ran += len(chunk)
        elapsed += dur
        avg = elapsed / ran
        eta = max(total_queries - ran, 0) * avg
        if batch_index == 0:
            # One compact table per phase: a header row, then one row per batch.
            print(
                f"\t{'done':>9}  {'elapsed':>10}  {'avg/q':>10}  {'ETA':>10}",
                flush=True,
            )
        print(
            f"\t{f'{ran}/{total_queries}':>9}  {_fmt_dur(elapsed):>10}  "
            f"{_fmt_dur(avg):>10}  {_fmt_dur(eta):>10}",
            flush=True,
        )
    return _pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]


def _prefix_is_cte(prefix):
    """True when ``prefix`` is a ``WITH name AS (...)`` CTE — the only case
    where materialization truly runs (a bare table name or a passthrough
    prefix materializes nothing)."""
    text = prefix.strip() if prefix else ""
    return bool(text) and _PREFIX_CTE_RE.match(prefix) is not None


def _materialize_and_report(conn, prefix, where):
    """Materialize ``prefix`` on ``conn`` for the ``where`` run (``"sample"``
    or ``"full data"``) and return the effective prefix string. When a CTE
    temp table is actually built, print the timed "Materializing prefix as a
    temp table <name> for the <where> run..." lines (a non-CTE prefix
    materializes nothing and prints nothing)."""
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
        return eff
    eff, _ = _materialize.materialize_prefix(conn, prefix)
    return eff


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
    """Row-key equality treating NaN == NaN as equal."""
    for x, y in zip(a, b):
        if x != y and not ((x != x) and (y != y)):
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
            cur = cur[cur[col] <= p] if direction == "asc" else cur[cur[col] >= p]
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
               top_k=None, top_p=None, order_by=None):
    """See the module docstring. Returns the result ``pandas.DataFrame``."""
    # Clear any stale kill switch left by a previous sweep, then announce the
    # handle so a caller watching the output knows how to stop this sweep.
    if os.path.exists(STOP_FILE):
        try:
            os.remove(STOP_FILE)
        except OSError:
            pass
    print(
        f"[duckloop] to stop this sweep at any time, create {STOP_FILE}  "
        f"(e.g.  touch {STOP_FILE} )",
        flush=True,
    )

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

    if logger is not None:
        logger.event("loop_start")

    sample_conn = None
    try:
        # ---- 1. rewire to the sample database ----
        sample_conn, sample_path = _open_sample_connection(conn)
        sample_name = Path(sample_path).name

        # ---- 2. materialize + loop over the sample ----
        eff_sample = _materialize_and_report(sample_conn, prefix, where="sample")
        print(f"Looping over the sampled database {sample_name}...", flush=True)
        combined = _run_batches(
            sample_conn, eff_sample, indexed, sql_params,
            total_queries=n_queries, logger=logger, kind="sample",
            db_name=sample_name,
        )

        # ---- 3. decide whether trimming applies ----
        if not trimming_requested:
            # No trim knobs: return the sample results, sorted by order_by if
            # one was given.
            print(f"No trimming requested; returning the results on the sampled database {sample_name}.", flush=True)
            return _finalize(combined, order_cols)

        # top_k row target, computed ONCE from the sample result size
        # (n_queries) and reused for the full pass so re-selecting over the
        # survivors never shrinks it further.
        m = _topk_m(top_k, n_queries) if top_k is not None else None

        if m == 0:
            # top_k target rounds down to zero — return all sample rows.
            print(
                f"top_k target is 0 (int({top_k:g} * {n_queries}) == 0): "
                f"returning all results over the sampled database {sample_name}.",
                flush=True,
            )
            return _finalize(combined, order_cols)

        if not _one_row_per_query(combined, n_queries):
            # Trimming assumption violated — cannot trim; return sample rows.
            print(
                f"Trimming not supported: some query produced more than one "
                f"row. Returning the results on the sampled database "
                f"{sample_name}. duckloop runs the full data for you only if "
                f"each query produces one row.",
                flush=True,
            )
            return _finalize(combined, order_cols)

        # ---- select the surviving queries from the sample ranking ----
        ranked = _rank(combined, order_cols)
        selected = _selected_indices(ranked, order_cols, m, top_p_pairs)
        # Preserve the ranked order of the survivors for a deterministic sweep.
        selected_idx = [i for i in ranked[_QIDX].tolist() if i in selected]
        candidate_parts = [(i, parts[i]) for i in selected_idx]


        if not candidate_parts:
            # Empty top_k ∩ top_p — nothing survives; no row is force-kept.
            print(
                "No queries survived trimming (empty selection); returning an "
                "empty result.",
                flush=True,
            )
            # Slice to zero rows FIRST (no data copy), then drop the tag — the
            # empty frame keeps the result's columns/dtypes without copying all
            # of ``combined``.
            return combined.iloc[0:0].drop(columns=[_QIDX]).reset_index(drop=True)

        # ---- 4. full-data pass over the survivors on the original conn ----
        n_full = len(candidate_parts)
        print(
            f"Run {n_full} surviving queries on the full data "
            f"{Path(_database_path(conn)).name}...",
            flush=True,
        )
        eff_full = _materialize_and_report(conn, prefix, where="full data")
        full_chunks = _index_chunks(
            _chunker.make_chunks([p for _, p in candidate_parts])
        )
        # Re-attach the ORIGINAL query indices so ranking ties stay stable.
        orig_iter = iter(i for i, _ in candidate_parts)
        full_indexed = [
            [(next(orig_iter), part) for _, part in chunk] for chunk in full_chunks
        ]
        combined_full = _run_batches(
            conn, eff_full, full_indexed, sql_params,
            total_queries=len(candidate_parts), logger=logger, kind="full",
            db_name=Path(_database_path(conn)).name,
        )

        # ---- apply the same selection to the full-data results ----
        if _one_row_per_query(combined_full, len(candidate_parts)):
            ranked_full = _rank(combined_full, order_cols)
            final_sel = _selected_indices(ranked_full, order_cols, m, top_p_pairs)
            result = ranked_full[ranked_full[_QIDX].isin(final_sel)]
            result = result.drop(columns=[_QIDX]).reset_index(drop=True)
        else:
            # A survivor stopped being one-row on the full table — return the
            # survivors' rows, globally sorted, untrimmed.
            result = _rank(combined_full, order_cols).drop(
                columns=[_QIDX]
            ).reset_index(drop=True)

        print(
            f"The top results over the full data ({len(result)} rows) are "
            f"returned.",
            flush=True,
        )
        return result
    finally:
        if sample_conn is not None:
            sample_conn.close()
        if logger is not None:
            logger.event("loop_end")
