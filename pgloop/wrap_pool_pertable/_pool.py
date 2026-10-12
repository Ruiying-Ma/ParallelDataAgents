"""Worker pool for a con.loop pass (PostgreSQL).

A PostgreSQL session executes one statement at a time (psycopg serializes all
cursors of a connection), so each worker thread owns its OWN connection to the
tier database (option A: plain ``psycopg.connect`` per worker, closed at the end
of the pass). ``w = min(8, #queries)`` workers each run at
``(ceil(m / w), ceil(t / w))``.

Per-query kill: ``statement_timeout`` on every worker session (server-enforced);
a query cancelled by it (SQLSTATE 57014, ``QueryCanceled``) is DISCARDED. The
session stays usable (autocommit), so no cursor is thrown away.

Same contract and progress table as duckloop's ``_run_pool_mem``.
"""
from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as _pd
from psycopg import errors as _errors

from . import _conn, _sql
from ._ui import _POOL_WORKERS, _PROGRESS_PRINT_INTERVAL_S, _fmt_dur, _per_query_timeout


def n_workers(total_queries):
    """``w = min(8, #queries)``."""
    return max(1, min(_POOL_WORKERS, int(total_queries)))


def run_pool(dbname, eff_prefix, indexed_chunks, sql_params, *, total_queries,
             mem_bytes, threads, logger, kind, schema=None, timeout=None,
             start_ran=0, start_elapsed=0.0, batch_index_offset=0):
    """Run each part individually across ``w`` worker sessions on ``dbname``
    (``search_path`` = the scratch ``schema`` first when given). ``timeout``:
    per-query seconds (``None`` -> the dynamic small-pass limit; ``0`` -> none).
    Returns ``(combined_df_or_None, ran, elapsed_wall, per_q, discarded)``."""
    items = [(idx, part) for chunk in indexed_chunks for (idx, part) in chunk]
    results, per_q, discarded = {}, {}, []
    lock = threading.Lock()
    tl = threading.local()
    opened = []
    w = n_workers(total_queries)
    mem_w, thr_w = _conn.share(mem_bytes, threads, w)
    if timeout is None:
        timeout = _per_query_timeout(total_queries, _POOL_WORKERS)
    search_path = [schema, "public"] if schema else None
    params = _conn.params_or_none(sql_params)

    def _session():
        c = getattr(tl, "conn", None)
        if c is None:
            c = _conn.connect_tier(dbname, mem_w, thr_w, search_path=search_path,
                                   timeout_s=timeout)
            tl.conn = c
            with lock:
                opened.append(c)
        return c

    def _run_one(item):
        idx, part = item
        c = _session()
        t0 = time.perf_counter()
        try:
            with c.cursor() as cur:
                cur.execute(eff_prefix + _sql.wrap(idx, part), params)
                df = _conn.fetch_df(cur, typed_numeric=True)
        except _errors.QueryCanceled:
            with lock:
                discarded.append(idx)
            return
        dt = time.perf_counter() - t0
        with lock:
            if df is not None:
                results[idx] = df
            per_q[idx] = dt

    def _row(ran_now, elapsed_now):   # one progress-table row (incl. running kills)
        avg = elapsed_now / ran_now if ran_now else 0.0
        eta = max(total_queries - ran_now, 0) * avg
        print(f"\t{f'{ran_now}/{total_queries}':>9}  {_fmt_dur(elapsed_now):>10}  "
              f"{_fmt_dur(avg):>10}  {_fmt_dur(eta):>10}  "
              f"{len(discarded):>7}", flush=True)

    if batch_index_offset == 0:   # header once, before the first row
        print(f"\t{'done':>9}  {'elapsed':>10}  {'avg/q':>10}  {'ETA':>10}  "
              f"{'killed':>7}", flush=True)
    t_wall = time.perf_counter()
    done = 0
    last_print = t_wall
    try:
        if items:
            if logger is not None:
                logger.event("batch_start", kind=kind,
                             batch_index=batch_index_offset, n_parts=len(items))
            with ThreadPoolExecutor(max_workers=min(w, len(items))) as pool:
                futs = [pool.submit(_run_one, it) for it in items]
                for fut in as_completed(futs):
                    fut.result()   # propagate a non-timeout error
                    done += 1
                    now = time.perf_counter()
                    if now - last_print >= _PROGRESS_PRINT_INTERVAL_S:
                        _row(start_ran + done, start_elapsed + (now - t_wall))
                        last_print = now
            if logger is not None:
                logger.event("batch_end", kind=kind,
                             batch_index=batch_index_offset, n_parts=len(items))
    finally:
        for c in opened:
            _conn.close_quietly(c)
    wall = time.perf_counter() - t_wall
    ran = start_ran + len(items)
    elapsed = start_elapsed + wall
    _row(ran, elapsed)   # final row always prints, so completion shows immediately
    if not results:
        return None, ran, elapsed, per_q, discarded
    dfs = [results[i] for i in sorted(results)]
    combined = _pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]
    return combined, ran, elapsed, per_q, discarded


def run_inline(conn, eff_prefix, indexed_chunks, sql_params, *, total_queries,
               logger, kind, start_ran=0, start_elapsed=0.0, batch_index_offset=0):
    """The single-query path (no pool, no per-query timeout): run each part on
    ``conn`` (a session already at the full budget). Same 5-tuple contract with
    no discards. Prints the same progress table."""
    items = [(idx, part) for chunk in indexed_chunks for (idx, part) in chunk]
    results, per_q = {}, {}
    params = _conn.params_or_none(sql_params)
    if batch_index_offset == 0:
        print(f"\t{'done':>9}  {'elapsed':>10}  {'avg/q':>10}  {'ETA':>10}  "
              f"{'killed':>7}", flush=True)
    t_wall = time.perf_counter()
    if items and logger is not None:
        logger.event("batch_start", kind=kind, batch_index=batch_index_offset,
                     n_parts=len(items))
    for idx, part in items:
        t0 = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute(eff_prefix + _sql.wrap(idx, part), params)
            df = _conn.fetch_df(cur, typed_numeric=True)
        per_q[idx] = time.perf_counter() - t0
        if df is not None:
            results[idx] = df
    if items and logger is not None:
        logger.event("batch_end", kind=kind, batch_index=batch_index_offset,
                     n_parts=len(items))
    wall = time.perf_counter() - t_wall
    ran = start_ran + len(items)
    elapsed = start_elapsed + wall
    avg = elapsed / ran if ran else 0.0
    print(f"\t{f'{ran}/{total_queries}':>9}  {_fmt_dur(elapsed):>10}  "
          f"{_fmt_dur(avg):>10}  {_fmt_dur(max(total_queries - ran, 0) * avg):>10}  "
          f"{0:>7}", flush=True)
    if not results:
        return None, ran, elapsed, per_q, []
    dfs = [results[i] for i in sorted(results)]
    combined = _pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]
    return combined, ran, elapsed, per_q, []
