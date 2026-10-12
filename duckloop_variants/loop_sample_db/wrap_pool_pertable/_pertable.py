"""wrap_pool_pertable overrides for ``con.execute`` / ``con.loop``.

Reuses EVERY helper from wrap_pool's ``_sample`` (materialize/pool/estimate/
print/finalize/trim/escalate); only the two orchestration entry points differ:

* ``run_exec`` (con.execute): run S1..S5 (primary + replicas) at an EQUAL
  ceil(budget/5) — the primary's read-write handle is throttled to /5 for the
  run and restored afterwards; replicas run read-only at /5 (share=#reps+1),
  overlapping the primary. Same for the larger tier L1..L5. The full-data tier
  keeps full budget.

* ``run_passes`` (con.loop): with >1 query, materialize the prefix into a
  per-call IN-MEMORY catalog (the base sample is read-only) then reservoir-
  SUB-sample the terminal CTE (default 10k rows small / 100k large, per (task, sf)
  from DUCKLOOP_SUBSAMPLE) and loop
  over that via the worker pool (the larger tier has only a 1-hour safety cap per
  query); a single query instead inlines the sub-sampled prefix (no table, no
  pool), like wrap_pool's single-query shortcut; the top-1 stddev runs on the replicas over THEIR OWN
  same-size reservoir sub-sample (apples-to-apples), budget split across the
  replicas (÷4).

Importing this module monkeypatches ``_sample.run_exec`` / ``_sample.run_passes``
so ``LoopConnection.execute`` and ``_loop.loop`` (which call ``_sample.*``) use
these versions without further wiring.
"""
from __future__ import annotations

import contextlib
import functools
import math
import os
import threading
import time
import uuid
from collections import namedtuple
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import duckdb

from . import _materialize, _sample, _stddev, cost_estimate as _ce
from .cost_estimate.config import _parse_bytes as _ce_parse_bytes
from .cost_estimate.constants import BUDGET_FRACTION as _CE_BUDGET_FRACTION

_pd = _sample._pd

# Reservoir row targets for the con.loop prefix sub-sample, per tier. The runner
# sets DUCKLOOP_SUBSAMPLE="small,large" per (task, sf) (runner._loop_subsample,
# the same table as pgloop); 10k / 100k when unset.
def _subsample_rows():
    try:
        small, large = (int(v) for v in os.environ["DUCKLOOP_SUBSAMPLE"].split(","))
        return small, large
    except (KeyError, ValueError):
        return 10_000, 100_000


_SMALL_SUBSAMPLE, _LARGE_SUBSAMPLE = _subsample_rows()

# Per-query cap on the larger-sample pool. A safety net only, not a budget: the
# small-sample pass keeps its dynamic _SMALL_PASS_LIMIT-derived limit.
_LARGE_TIER_TIMEOUT_S = 3600.0


# ── shared small helpers ─────────────────────────────────────────────────────
def _restore_cfg(con, memory_limit, threads):
    """Re-apply the caller's FULL memory_limit / threads to ``con`` (undo a
    temporary /share throttle). Unset settings are left alone."""
    if memory_limit is not None:
        with contextlib.suppress(Exception):
            con.execute(f"PRAGMA memory_limit='{memory_limit}'")
    if threads is not None:
        with contextlib.suppress(Exception):
            con.execute(f"PRAGMA threads={int(threads)}")


def _open_sample(path, threads, memory_limit):
    """Open the larger-tier sample READ-ONLY. Its pooled prefix + sub-sample go to
    a per-call in-memory catalog (``_attach_scratch``), never into this file.
    Spilling is forbidden; the progress bar is silenced."""
    con = duckdb.connect(str(path), read_only=True)
    if threads is not None:
        with contextlib.suppress(Exception):
            con.execute(f"PRAGMA threads={int(threads)}")
    if memory_limit is not None:
        with contextlib.suppress(Exception):
            con.execute(f"PRAGMA memory_limit='{memory_limit}'")
    with contextlib.suppress(Exception):
        con.execute("SET max_temp_directory_size='0B'")
    _sample._set_progress_bar(con, False)
    return con


# ── per-call in-memory scratch catalog for the pooled prefix ────────────────
_Scratch = namedtuple("_Scratch", "name search_path cur")


def _attach_scratch(conn):
    """Attach a FRESH, uniquely-named ':memory:' catalog for ONE pooled pass and
    return it with a dedicated cursor whose search_path resolves bare names
    scratch-first, then the (read-only) base. Unique per call so concurrent calls,
    even on a shared DuckDB instance, never share or clobber a prefix.
    (READ_WRITE) is mandatory: the default ':memory:' ATTACH fails on a read-only
    primary."""
    name = f"duckloop_scratch_{uuid.uuid4().hex[:12]}"
    conn.execute(f"ATTACH ':memory:' AS \"{name}\" (READ_WRITE)")
    basedb = conn.execute("SELECT current_database()").fetchone()[0]
    sp = f'"{name}","{basedb}"'
    cur = conn.cursor()
    cur.execute(f"SET search_path='{sp}'")
    return _Scratch(name, sp, cur)


def _detach_scratch(conn, scratch):
    """Close the scratch cursor and DETACH the catalog (frees the prefix's RAM)."""
    if scratch is None:
        return
    with contextlib.suppress(Exception):
        scratch.cur.close()
    with contextlib.suppress(Exception):
        conn.execute(f'DETACH "{scratch.name}"')


def _materialize_ctes_mem(scratch, ctes):
    """Materialize EVERY CTE into the scratch catalog in declaration order (a later
    body reads an earlier CTE by bare name -> resolved in scratch through the
    scratch cursor's search_path). A recursive body is retried under
    WITH RECURSIVE. Pertable copy of ``_materialize._materialize_one_cte`` with a
    catalog-qualified target."""
    for name, body, aliases in ctes:
        cols = ("(" + ", ".join(f'"{a}"' for a in aliases) + ")") if aliases else ""
        tgt = f'"{scratch.name}"."{name}"'
        try:
            sel = f'SELECT * FROM ({body}) AS _dl{cols}' if aliases else body
            scratch.cur.execute(f'CREATE OR REPLACE TABLE {tgt} AS ({sel})')
        except Exception:
            scratch.cur.execute(
                f'CREATE OR REPLACE TABLE {tgt} AS '
                f'(WITH RECURSIVE "{name}"{cols} AS ({body}) SELECT * FROM "{name}")')


def _materialize_pool_mem(conn, prefix, where, scratch):
    """Pertable copy of ``_sample._materialize_pool``: the prefix's CTE tables go
    to the per-call in-memory scratch catalog, not the sample file. Returns
    ``(eff_prefix, mat_dur)``."""
    text = prefix.strip() if prefix else ""
    if not text:
        return prefix, 0.0
    ctes = _materialize.parse_ctes(conn, prefix)
    if not ctes:
        # bare existing-table name (or a clear error): referenced directly, no write
        eff, _tbl = _materialize.materialize_prefix(scratch.cur, prefix, temp=False)
        return eff, 0.0
    names = ", ".join(n for n, _b, _a in ctes)
    print(f"Materializing prefix as in-memory table(s) {names} for the {where} run...",
          flush=True)
    t0 = time.perf_counter()
    _materialize_ctes_mem(scratch, ctes)
    dur = time.perf_counter() - t0
    print(f"\t{_sample._fmt_dur(dur)}", flush=True)
    return "", dur


def _subsample_terminal(prefix, n_rows, scratch):
    """Replace the terminal CTE's scratch table with a reservoir sub-sample of
    ``n_rows`` rows (the pooled loop then runs over a small, fixed-size draw of the
    prefix). Returns the extra elapsed seconds. No-op for a non-CTE prefix."""
    ctes = _materialize.parse_ctes(scratch.cur, prefix)
    if not ctes:
        return 0.0
    term = ctes[-1][0]
    t0 = time.perf_counter()
    scratch.cur.execute(
        f'CREATE OR REPLACE TABLE "{scratch.name}"."{term}" AS '
        f'SELECT * FROM "{scratch.name}"."{term}" '
        f'USING SAMPLE reservoir({int(n_rows)} ROWS)')
    return time.perf_counter() - t0


def _prepare_prefix(conn, prefix, where, n_queries, n_rows):
    """Set up the prefix for one tier pass; returns ``(eff_prefix, mat_dur, scratch)``.

    * 1 query  -> INLINE the prefix with its terminal CTE reservoir-sub-sampled to
      ``n_rows`` (``_stddev.inline_prefix_subsample``): no table, no pool,
      ``scratch=None``. Same shortcut as wrap_pool, but sub-sampled.
      ``n_rows=None`` inlines the prefix unsampled (full-data tier).
    * >1 query -> materialize every CTE into a fresh per-call in-memory catalog,
      then reservoir-sub-sample the terminal table to ``n_rows``."""
    if n_queries <= 1:
        if n_rows is None:
            return _stddev.inline_prefix(prefix, ""), 0.0, None
        return _stddev.inline_prefix_subsample(conn, prefix, "", n_rows), 0.0, None
    scratch = _attach_scratch(conn)
    try:
        eff, mat_dur = _materialize_pool_mem(conn, prefix, where, scratch)
        if n_rows is not None:
            mat_dur += _subsample_terminal(prefix, n_rows, scratch)
    except Exception:
        _detach_scratch(conn, scratch)
        raise
    return eff, mat_dur, scratch


def _run_pool_mem(conn, eff_prefix, indexed_chunks, sql_params, *, total_queries,
                  logger, kind, scratch, timeout=None,
                  workers=_sample._POOL_WORKERS, start_ran=0, start_elapsed=0.0,
                  batch_index_offset=0):
    """Pertable copy of ``_sample._run_pool``. Differences: (1) every worker cursor
    gets the call's scratch ``search_path`` (cursors do NOT inherit it), so bare
    prefix names resolve in the in-memory catalog; (2) an explicit ``timeout``
    overrides the dynamic small-pass limit (used for the larger tier).
    Returns ``(combined_df_or_None, ran, elapsed_wall, per_q, discarded)``."""
    items = [(idx, part) for chunk in indexed_chunks for (idx, part) in chunk]
    results, per_q, discarded = {}, {}, []
    lock = threading.Lock()
    _tl = threading.local()
    if timeout is None:
        timeout = _sample._per_query_timeout(total_queries, workers)

    def _run_one(item):
        idx, part = item
        if getattr(_tl, "cur", None) is None:
            _tl.cur = conn.cursor()
            _tl.cur.execute(f"SET search_path='{scratch.search_path}'")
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
            df = cur.execute(eff_prefix + _sample._wrap(idx, part), sql_params).df()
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
        print(f"\t{f'{ran_now}/{total_queries}':>9}  {_sample._fmt_dur(elapsed_now):>10}  "
              f"{_sample._fmt_dur(avg):>10}  {_sample._fmt_dur(eta):>10}  "
              f"{len(discarded):>7}", flush=True)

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
            for fut in as_completed(futs):
                fut.result()   # propagate a non-timeout error (e.g. spill)
                done += 1
                now = time.perf_counter()
                if now - last_print >= _sample._PROGRESS_PRINT_INTERVAL_S:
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


def _run_survivor_pool(conn, prefix, run_indices, parts, sql_params, *,
                       logger, kind, where, n_rows):
    """Larger-tier pass, symmetric with the small pass. A single survivor is run
    INLINE (sub-sampled prefix, one batch, no pool); several survivors are run via
    the worker pool over the in-memory, reservoir-sub-sampled prefix, with only the
    1-hour safety cap per query. Returns ``(combined_or_None, per_q, mat_dur,
    discarded)``."""
    n = len(run_indices)
    eff, mat_dur, scratch = _prepare_prefix(conn, prefix, where, n, n_rows)
    try:
        indexed = _sample._index_survivors(run_indices, parts)
        if scratch is None:          # single survivor -> inline, one batch, no pool
            combined, _ran, _el, per_q = _sample._run_batches(
                conn, eff, indexed, sql_params, total_queries=n,
                logger=logger, kind=kind)
            discarded = []
        else:
            combined, _ran, _el, per_q, discarded = _run_pool_mem(
                conn, eff, indexed, sql_params, total_queries=n,
                logger=logger, kind=kind, scratch=scratch,
                timeout=_LARGE_TIER_TIMEOUT_S)
    finally:
        _detach_scratch(conn, scratch)
    return combined, per_q, mat_dur, discarded


# ── loop estimate (cost_estimate, on the bodies the loop actually reads) ─────
def _terminal_body(conn, prefix):
    """``(name, body)`` for the TERMINAL CTE, made SELF-CONTAINED: earlier CTEs are
    attached as a leading WITH, so the body plans on a connection where they do not
    exist as tables (the prefix lives in a per-call in-memory catalog, and on the
    larger sample nothing is materialized yet at estimate time). Column aliases are
    applied as ``_materialize_one_cte`` does. ``None`` for a non-CTE prefix."""
    ctes = _materialize.parse_ctes(conn, prefix)
    if not ctes:
        return None
    name, body, aliases = ctes[-1]
    if aliases:
        cols = "(" + ", ".join(f'"{a}"' for a in aliases) + ")"
        body = f"SELECT * FROM ({body}) AS _dl{cols}"
    if len(ctes) > 1:
        decls = [f'"{n}"' + (f'({", ".join(a)})' if a else "") + f" AS ({b})"
                 for n, b, a in ctes[:-1]]
        body = "WITH RECURSIVE " + ",\n".join(decls) + "\n" + body
    return name, body


def _subsampled(body, n_rows):
    """The terminal body as the LOOP reads it: a reservoir draw of ``n_rows`` rows
    (the planner estimates this as ``min(n_rows, |body|)``). ``None`` -> unsampled."""
    if n_rows is None:
        return body
    return (f"SELECT * FROM ({body}) AS _dls "
            f"USING SAMPLE reservoir({int(n_rows)} ROWS)")


def _estimate_loop_between(es_conn, ef_conn, parts, survivor_idx, per_q, prefix,
                           mat_dur, sizes, *, n_rows_s, n_rows_f, inline_s):
    """Pertable two-phase loop estimate ``(total, mat, query, mat_spill,
    query_spill)``, costed with ``cost_estimate`` on the bodies the loop ACTUALLY
    reads on each side.

    * pooled -> pooled  : mat = CTAS(full body); query = mean(Ef_q/Es_q) x sum(per_q),
                          q planned over the n_rows_s / n_rows_f sub-sample per side.
    * pooled -> inlined : same estimate, reported as mat=0, query=mat+query (the
                          inlined statement computes the prefix itself).
    * inlined -> inlined: the WHOLE inlined statement is one query:
                          est = per_q x Ef(inlined_f) / Es(inlined_s).
    Falls back to a product-of-ratios on a non-CTE prefix or an estimator error."""
    tb = _terminal_body(es_conn, prefix)
    inline_f = len(survivor_idx) == 1
    if tb and sizes and sizes.get("full_ndv"):
        name, body = tb
        try:
            budget = _ce.effective_budget(es_conn)
            if inline_s:                                      # inlined -> inlined
                i = survivor_idx[0]
                head_s = _stddev.inline_prefix_subsample(es_conn, prefix, "", n_rows_s)
                head_f = (_stddev.inline_prefix_subsample(es_conn, prefix, "", n_rows_f)
                          if n_rows_f is not None else _stddev.inline_prefix(prefix, ""))
                q = _sample._wrap(i, parts[i])                # exactly what ran
                est, spill = _ce.estimate_exec_time(
                    es_conn, ef_conn, head_s + q, per_q.get(i, 0.0), sizes, budget,
                    full_sql=head_f + q)
                if est is not None:
                    return est, 0.0, est, False, spill
            else:
                total, est_mat, est_query, mat_spill, query_spill = \
                    _ce.estimate_loop_time(
                        es_conn, ef_conn, parts, survivor_idx, per_q, name, body,
                        mat_dur, sizes, budget,
                        query_body_s=_subsampled(body, n_rows_s),
                        query_body_f=_subsampled(body, n_rows_f))
                if total is not None:
                    if inline_f:                              # pooled -> inlined
                        return total, 0.0, total, False, (mat_spill or query_spill)
                    return total, est_mat, est_query, mat_spill, query_spill
        except Exception:
            pass
    # fallback: product-of-ratios, on the self-contained body for the prefix scale
    try:
        s = {k: int(v) for k, v in (sizes.get("sample") or {}).items()}
        f = {k: int(v) for k, v in (sizes.get("full") or {}).items()}
    except Exception:
        return None, None, None, False, False
    est_mat, extra_ratios = 0.0, {}
    if tb:
        name, body = tb
        pf = _sample._scale_factor(es_conn, body, s, f)
        est_mat = (mat_dur or 0.0) * pf
        extra_ratios[name] = (1.0 / pf) if pf > 0 else 1.0
    est_query = sum(
        per_q.get(i, 0.0) * _sample._scale_factor(es_conn, parts[i], s, f, extra_ratios)
        for i in survivor_idx)
    if inline_f:
        return est_mat + est_query, 0.0, est_mat + est_query, False, False
    return est_mat + est_query, est_mat, est_query, False, False


# ── con.execute tier estimate (cost_estimate, per-side resources) ───────────
def _tier_resources(conn, memory_limit, threads, share):
    """``(budget_bytes, threads)`` a tier run has at an equal ``1/share`` split of
    the caller's ``memory_limit`` / ``threads`` -- the same ceiling split
    ``_stddev._apply_cfg`` applies. Derived from the caller's settings, NOT read
    back from ``conn`` (whose settings may still be throttled from its own run);
    ``conn`` is consulted only for a setting the caller left unset (never
    throttled, so its current value is what the run had)."""
    share = max(1, int(share))
    mem = _stddev._scale_mem(memory_limit, share)
    nbytes = _ce_parse_bytes(mem) if mem is not None else None
    budget = (_CE_BUDGET_FRACTION * nbytes) if nbytes else _ce.effective_budget(conn)
    thr = (max(1, math.ceil(int(threads) / share)) if threads is not None
           else _ce.thread_count(conn))
    return budget, thr


def _estimate_exec_tiers(es_conn, ef_conn, query, ts, sizes, res_s, res_f):
    """``(time, spill)`` on the Ef tier for ``query`` measured on Es
    (``ts * Ef / Es``), costed with ``cost_estimate`` -- the same model as the loop
    estimate -- with each side at its OWN resources: ``res_s`` = what the Es run
    had, ``res_f`` = what the Ef run will have (``(budget_bytes, threads)``).
    Product-of-ratios fallback (``spill=False``); ``(None, False)`` if neither
    works."""
    try:
        if sizes and sizes.get("full_ndv"):
            tf, spill = _ce.estimate_exec_time(
                es_conn, ef_conn, query, ts, sizes, res_s[0],
                budget_f=res_f[0], threads_s=res_s[1], threads_f=res_f[1])
            if tf is not None:
                return tf, spill
    except Exception:
        pass
    try:
        s = {k: int(v) for k, v in (sizes.get("sample") or {}).items()}
        f = {k: int(v) for k, v in (sizes.get("full") or {}).items()}
        if s and f:
            return ts * _sample._scale_factor(es_conn, query, s, f), False
    except Exception:
        pass
    return None, False


# ── con.execute (single query) ───────────────────────────────────────────────
def run_exec(sample_conn, query, parameters=None, *, original_path=None,
             large_path=None, threads=None, memory_limit=None, logger=None):
    """Interactive single-query execute — wrap_pool_pertable equal-budget variant.

    Runs the query on S1..S5 in parallel at ceil(budget/5) each (primary's rw
    handle throttled to /5 for the run, then restored), displays S1's result and
    the 5-sample stddev, then escalates through the larger sample (L1..L5, same
    /5 split) and finally the FULL data (full budget), asking [Y/N] before each
    escalation. Returns an ``_ExecResult`` of the last accepted tier."""
    query, _af_tokens, _af_ok = _materialize.autofix_sql(sample_conn, query)
    if _af_tokens:
        print(_materialize.autofix_log_line(_af_tokens, _af_ok, running="query"),
              flush=True)
    sample_path = _sample._database_path(sample_conn)

    # Equal budget across all small samples: primary + replicas each get /(#reps+1).
    n_small = len(_stddev.replica_paths(_stddev._REPLICAS_ENV))
    share_small = n_small + 1
    # Launch the replica small-sample queries UP FRONT (overlap the primary) at
    # the equal /share budget. No-op without replicas.
    _repl = _stddev.ReplicaExecRunner(
        query, parameters, memory_limit, threads, share=share_small)
    # Throttle the primary's rw handle to the SAME equal share for its run.
    if share_small > 1:
        _stddev._apply_cfg(sample_conn, memory_limit, threads, share_small)
    primary_restored = False

    def _restore_primary():
        nonlocal primary_restored
        if not primary_restored and share_small > 1:
            _restore_cfg(sample_conn, memory_limit, threads)
        primary_restored = True

    if logger is not None:
        logger.event("exec_start", kind="sample")
    t0 = time.perf_counter()
    try:
        cur = (sample_conn.execute(query, parameters) if parameters is not None
               else sample_conn.execute(query))
        has_result = getattr(sample_conn, "description", None) is not None
        if not has_result:
            _repl.close()
            _restore_primary()
            if logger is not None:
                logger.event("exec_end", kind="sample")
            return _sample._ExecResult(None)
        sample_df = cur.df()
    except Exception as e:
        _repl.close()
        _restore_primary()
        if _sample._is_spill_error(e):
            print(f"\n{_sample._spill_msg('the small sample')}", flush=True)
            return _sample._ExecResult(None)
        raise
    dur = time.perf_counter() - t0
    if logger is not None:
        logger.event("exec_end", kind="sample")

    print(flush=True)
    if _sample._print_results_capped(
            "Estimated query results (estimated on a sample)", sample_df):
        dumped = _sample._dump_full_result(sample_df)
        if dumped:
            print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)

    small_sidecar = _sample._sidecar_for(sample_path)
    tiers = []
    if large_path and original_path:
        tiers.append({"path": str(large_path), "is_full": False,
                      "sidecar": _sample._sidecar_for(str(large_path))})
    if original_path:
        prev_sc = tiers[-1]["sidecar"] if tiers else small_sidecar
        tiers.append({"path": str(original_path), "is_full": True,
                      "sidecar": prev_sc})

    if not tiers:
        _repl.close()
        _restore_primary()
        print(
            "This connection is in-memory; there is no full database to run on. "
            "The estimated result (shown above) is returned.",
            flush=True,
        )
        return _sample._ExecResult(sample_df)

    # 5-sample stddev on the small pass (primary + replicas ran at equal budget).
    try:
        _rep_dfs = _repl.results()
        _line = _stddev.format_line(
            "this query", [sample_df] + _rep_dfs, ordered=_stddev.is_ordered(query))
        if _line:
            print("\n" + _line, flush=True)
    except Exception:
        _repl.close()
    # The primary's small-sample file is not used again (tiers open their own
    # connections); restore its full budget now.
    _restore_primary()

    to_close = []
    try:
        prev_conn, prev_ts, prev_df = sample_conn, dur, sample_df
        prev_sidecar, prev_name = small_sidecar, "the estimation"
        prev_share = share_small          # the small pass ran at an equal 1/share split
        for tier in tiers:
            tier_conn = _sample._open_full_connection(
                tier["path"], threads, memory_limit, forbid_spill=True)
            to_close.append(tier_conn)
            tier_name = Path(tier["path"]).name
            target = "the full data" if tier["is_full"] else "a larger sample"
            named = f"{target} {tier_name}" if tier["is_full"] else target
            sizes = _sample._tier_sizes(prev_sidecar, tier["sidecar"], tier["is_full"])
            # Each side at its own resources: Es = what the previous run had (its
            # 1/share split), Ef = what this tier's run will have (1/share for the
            # larger tier's L1..L5, the whole budget for the full data).
            tier_share = (1 if tier["is_full"] else
                          len(_stddev.replica_paths(_stddev._LARGE_REPLICAS_ENV)) + 1)
            est, est_spill = _estimate_exec_tiers(
                prev_conn, tier_conn, query, prev_ts, sizes,
                _tier_resources(prev_conn, memory_limit, threads, prev_share),
                _tier_resources(tier_conn, memory_limit, threads, tier_share))
            proceed = _sample._ask_proceed(
                f"Elapsed on {prev_name}: {_sample._fmt_dur(prev_ts)}. Estimated time on "
                f"{named}: {_sample._fmt_est(est)}"
                f"{' (possible disk spill)' if est_spill else ''}. "
                f"Proceed to run this query on {target}? [Y/N]: "
            )
            if not proceed:
                print(
                    f"Not proceeding to {target}; the results shown above are "
                    f"returned.",
                    flush=True,
                )
                return _sample._ExecResult(prev_df)
            # LARGER tier: run L1..L5 at an equal /(#large_reps+1) split — throttle
            # the primary large connection and launch the large replicas (overlap).
            if not tier["is_full"]:
                n_large = len(_stddev.replica_paths(_stddev._LARGE_REPLICAS_ENV))
                share_large = n_large + 1
                if share_large > 1:
                    _stddev._apply_cfg(tier_conn, memory_limit, threads, share_large)
                _ltier_repl = _stddev.ReplicaExecRunner(
                    query, parameters, memory_limit, threads,
                    env=_stddev._LARGE_REPLICAS_ENV, share=share_large)
            else:
                _ltier_repl = None
            kind = "full" if tier["is_full"] else "large"
            if logger is not None:
                logger.event("exec_start", kind=kind)
            ctx = _sample._progress_bar(tier_conn) if tier["is_full"] else contextlib.nullcontext()
            try:
                with ctx:
                    t1 = time.perf_counter()
                    tier_df = ((tier_conn.execute(query, parameters) if parameters is not None
                                else tier_conn.execute(query)).df())
                    tier_dur = time.perf_counter() - t1
            except Exception as e:
                if _ltier_repl is not None:
                    _ltier_repl.close()
                if _sample._is_spill_error(e):
                    where = "the full data" if tier["is_full"] else "the larger sample"
                    print(f"\n{_sample._spill_msg(where)}", flush=True)
                    return _sample._ExecResult(prev_df)
                raise
            if logger is not None:
                logger.event("exec_end", kind=kind)
            print(flush=True)
            if tier["is_full"]:
                if _sample._print_results_capped(
                    f"Query results on the full data {tier_name} "
                    f"({len(tier_df)} rows)"
                    if len(tier_df) <= _sample._ROW_DISPLAY_CAP
                    else f"Query results on the full data {tier_name}",
                    tier_df):
                    dumped = _sample._dump_full_result(tier_df)
                    if dumped:
                        print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)
                print(f"Elapsed on {target}: {_sample._fmt_dur(tier_dur)}.", flush=True)
                next_prev_name = target
            else:
                if _sample._print_results_capped(
                    "Estimated query results (estimated on a larger sample)",
                    tier_df):
                    dumped = _sample._dump_full_result(tier_df)
                    if dumped:
                        print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)
                # 5-sample stddev on the larger tier (primary large + replicas).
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
            prev_share = tier_share
        return _sample._ExecResult(prev_df)
    finally:
        _restore_primary()
        for c in to_close:
            with contextlib.suppress(Exception):
                c.close()


# ── con.loop (templated sweep) ───────────────────────────────────────────────
def run_passes(conn, prefix, chunks, sql_params, logger=None,
               top_k=None, top_p=None, order_by=None,
               param_keys=None, param_combos=None,
               original_path=None, large_path=None, threads=None, memory_limit=None):
    """con.loop — wrap_pool_pertable variant. See module docstring: the small and
    larger passes each loop over a reservoir SUB-sample (10k / 100k rows) of the
    prefix, and the top-1 stddev runs on the replicas over their own same-size
    sub-sample."""
    trimming_requested = top_k is not None or top_p is not None
    order_cols = None
    top_p_pairs = None
    if trimming_requested:
        if order_by is None:
            raise ValueError(
                "duckloop: top_k / top_p require order_by — pass "
                "order_by=[(column, 'asc'|'desc'), ...].")
        order_cols = _sample._normalize_order_by(order_by)
    elif order_by is not None:
        order_cols = _sample._normalize_order_by(order_by)

    if top_k is not None:
        top_k = float(top_k)
        if not (0 <= top_k < 1):
            raise ValueError(f"duckloop: top_k is a ratio in [0, 1), got {top_k!r}.")
    if top_p is not None:
        top_p_pairs = _sample._normalize_top_p(top_p, order_cols)

    parts = [p for chunk in chunks for p in chunk]
    n_queries = len(parts)
    indexed = _sample._index_chunks(chunks)
    per_q_timeout = _sample._per_query_timeout(n_queries)
    m = _sample._topk_m(top_k, n_queries) if top_k is not None else None

    if logger is not None:
        logger.event("loop_start")

    to_close = []
    scratch = None
    try:
        sample_path = _sample._database_path(conn)

        # ---- 1. materialize the prefix on the sample, then sub-sample to 10k ----
        # >1 query: in-memory prefix + reservoir sub-sample + pool (dynamic small-pass
        # time limit). 1 query: inline the sub-sampled prefix, run as one batch (no
        # table, no pool, no timeout) -- wrap_pool's single-query shortcut.
        use_pool = n_queries > 1
        eff_sample, mat_dur, scratch = _prepare_prefix(
            conn, prefix, "estimation", n_queries, _SMALL_SUBSAMPLE)
        if use_pool:
            _run = functools.partial(_run_pool_mem, scratch=scratch)
        else:
            def _run(*a, **k):   # inline path: same 5-tuple contract, no discards
                c, r, e, pq = _sample._run_batches(*a, **k)
                return c, r, e, pq, []
        sample_conn = conn
        print("\nEstimating the sweep on a sample...", flush=True)

        discarded = []
        combined, ran, elapsed, per_q, disc0 = _run(
            sample_conn, eff_sample, indexed[:1], sql_params,
            total_queries=n_queries, logger=logger, kind="sample",
        )
        discarded += disc0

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
            print(f"{head}: {killed[:_sample._DISCARD_PREVIEW]}", flush=True)
            if n_killed > _sample._DISCARD_PREVIEW:
                dumped_d = _sample._dump_discarded(rows, cols, None)
                where = (f"the full list of {n_killed} discarded candidates "
                         f"is stored in {dumped_d.path} "
                         f"(~{dumped_d.tokens} tokens, {dumped_d.lines} lines)" if dumped_d
                         else f"({n_killed - _sample._DISCARD_PREVIEW} more, not shown)")
                print(f"... and {n_killed - _sample._DISCARD_PREVIEW} more; {where}",
                      flush=True)
            return _pd.DataFrame()

        # ---- INTERACTION 1: pause after the first batch ----
        rest = indexed[1:]
        if rest:
            print(flush=True)
            _sample._print_results_capped(
                f"Estimated results for the first batch "
                f"({ran} of {n_queries} queries)",
                _sample._finalize(combined, order_cols, param_keys, param_combos),
            )
            avg = elapsed / ran if ran else 0.0
            eta = max(n_queries - ran, 0) * avg
            proceed = _sample._ask_proceed(
                f"Finishing the remaining {n_queries - ran} queries on the sample "
                f"is estimated at ~{_sample._fmt_dur(eta)} (see the ETA column above). "
                f"Proceed with the rest of the estimation pass? [Y/N]: "
            )
            if not proceed:
                print(
                    "Stopping after the first batch; its estimated results "
                    "(shown above) are returned.",
                    flush=True,
                )
                return _sample._finalize(combined, order_cols, param_keys, param_combos)
            print(flush=True)
            df_rest, ran, elapsed, per_q_rest, disc1 = _run(
                sample_conn, eff_sample, rest, sql_params,
                total_queries=n_queries, logger=logger, kind="sample",
                start_ran=ran, start_elapsed=elapsed, batch_index_offset=1,
            )
            per_q.update(per_q_rest)
            discarded += disc1
            if df_rest is not None:
                combined = _pd.concat([combined, df_rest], ignore_index=True)

        # ---- sample pass complete: show all results ----
        sample_results = _sample._finalize(combined, order_cols, param_keys, param_combos)
        print(flush=True)
        if _sample._print_results_capped(
            f"Estimated results for all {n_queries} queries",
            sample_results,
        ):
            dumped = _sample._dump_full_result(sample_results)
            if dumped:
                print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)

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
            print(f"{head}: {killed[:_sample._DISCARD_PREVIEW]}", flush=True)
            if n_killed > _sample._DISCARD_PREVIEW:
                dumped_d = _sample._dump_discarded(rows, cols, dumped.path if dumped else None)
                where = (f"the full list of {n_killed} discarded candidates "
                         f"is stored in {dumped_d.path} "
                         f"(~{dumped_d.tokens} tokens, {dumped_d.lines} lines)" if dumped_d
                         else f"({n_killed - _sample._DISCARD_PREVIEW} more, not shown)")
                print(f"... and {n_killed - _sample._DISCARD_PREVIEW} more; {where}",
                      flush=True)

        if not original_path:
            print(
                "This connection is in-memory; there is no full database to run "
                "on. The estimated results (shown above) are returned.",
                flush=True,
            )
            return sample_results

        # ---- survivors after pass 1: top_k INTERSECT top_p ----
        completed = [i for i in range(n_queries) if i not in set(discarded)]
        if trimming_requested and _sample._one_row_per_query(combined, len(completed)):
            ranked = _sample._rank(combined, order_cols)
            selected = _sample._selected_indices(ranked, order_cols, m, top_p_pairs)
            survivors = [i for i in ranked[_sample._QIDX].tolist() if i in selected]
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
            return combined.iloc[0:0].drop(columns=[_sample._QIDX]).reset_index(drop=True)

        # ---- the ONE escalation tier (sf>=100: the larger sample; else full) ----
        small_sidecar = _sample._sidecar_for(sample_path)
        if large_path:
            tier = {"path": str(large_path), "is_full": False,
                    "sidecar": _sample._sidecar_for(str(large_path)),
                    "where": "larger sample", "target": "a larger sample"}
        else:
            tier = {"path": str(original_path), "is_full": True,
                    "sidecar": small_sidecar, "where": "full data",
                    "target": "the full data"}

        n_run = len(survivors)
        n_desc = _sample._survivor_desc(trimmed, top_k, top_p, n_run)
        tier_name = Path(tier["path"]).name
        target = tier["target"]
        named = f"{target} {tier_name}" if tier["is_full"] else target
        # Both tiers are opened READ-ONLY; the larger-sample tier's pooled prefix +
        # sub-sample live in a per-call in-memory catalog (_attach_scratch). (This variant is sf100-only, so the tier is always the larger
        # sample — the read-only branch is a sf<100 safety fallback.)
        if tier["is_full"]:
            tier_conn = _sample._open_full_connection(
                tier["path"], threads, memory_limit, forbid_spill=True)
        else:
            tier_conn = _open_sample(tier["path"], threads, memory_limit)
        to_close.append(tier_conn)

        # ---- estimate the tier from the small sample, then ask ----
        sizes = _sample._tier_sizes(small_sidecar, tier["sidecar"], tier["is_full"])
        per_q_est = per_q
        if use_pool and elapsed > 0:
            work = sum(per_q.values()) + len(discarded) * per_q_timeout
            factor = work / elapsed
            if factor > 1:
                per_q_est = {i: t / factor for i, t in per_q.items()}
        est_total, est_mat, est_query, mat_spill, query_spill = _estimate_loop_between(
            sample_conn, tier_conn, parts, survivors, per_q_est, prefix, mat_dur, sizes,
            n_rows_s=_SMALL_SUBSAMPLE,
            n_rows_f=None if tier["is_full"] else _LARGE_SUBSAMPLE,   # full tier: unsampled
            inline_s=not use_pool)
        # Cross-sample stddev of the TOP-1 query — primary value reused from the
        # 10k loop `combined`; replicas run the top-1 over their OWN 10k reservoir
        # sub-sample of the prefix (apples-to-apples), budget split across the
        # replicas (÷4). Numeric-output gate; never fatal.
        try:
            _qids = combined[_sample._QIDX]
            if order_cols:
                _ranked_s = _sample._rank(combined, order_cols)
                _top1 = (int(_ranked_s[_sample._QIDX].iloc[0])
                         if _ranked_s is not None and not _ranked_s.empty
                         else int(_qids.min()))
            else:
                _top1 = int(_qids.min())
            _primary_top1 = (combined[combined[_sample._QIDX] == _top1]
                             .drop(columns=[_sample._QIDX]).reset_index(drop=True))
            if _stddev.numeric_columns(_primary_top1):
                _rep_dfs = _stddev.run_top1_subsampled_on_replicas(
                    prefix, parts[_top1], _SMALL_SUBSAMPLE, sql_params,
                    memory_limit=memory_limit, threads=threads)
                _line = _stddev.format_line(
                    "the top-1 query", [_primary_top1] + _rep_dfs,
                    ordered=_stddev.is_ordered(parts[_top1]))
                if _line:
                    print("\n" + _line, flush=True)
        except Exception:
            pass

        spill_note = " (possible disk spill)"
        proceed = _sample._ask_proceed(
            f"Running {n_desc} on {named} is estimated at "
            f"{_sample._fmt_est(est_total)} (materialization {_sample._fmt_est(est_mat)}"
            f"{spill_note if mat_spill else ''}, "
            f"query execution {_sample._fmt_est(est_query)}"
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

        # ---- run the pass on the terminal tier ----
        print(f"\nRunning {n_desc} on {named}...", flush=True)
        try:
            if tier["is_full"]:
                # sf<100 safety path (this variant is sf100-only): full data uses
                # wrap's TEMP + fused batches, no sub-sample.
                combined_tier, per_q_tier, mat_tier = _sample._run_survivor_batches(
                    tier_conn, prefix, survivors, parts, sql_params, logger=logger,
                    kind="full", where=tier["where"], progress=True)
                disc_tier = []
            else:
                combined_tier, per_q_tier, mat_tier, disc_tier = _run_survivor_pool(
                    tier_conn, prefix, survivors, parts, sql_params, logger=logger,
                    kind="large", where=tier["where"], n_rows=_LARGE_SUBSAMPLE)
        except Exception as e:
            if _sample._is_spill_error(e):
                where = "the full data" if tier["is_full"] else "the larger sample"
                print(f"\n{_sample._spill_msg(where)}", flush=True)
                return sample_results
            raise
        if combined_tier is None:
            print(
                "\nEvery surviving query was killed on the larger sample for "
                "exceeding the per-query limit; the small-sample results (shown "
                "above) are returned.",
                flush=True,
            )
            return sample_results

        completed_large = [i for i in survivors if i not in set(disc_tier)]
        if trimmed and _sample._one_row_per_query(combined_tier, len(completed_large)):
            ranked_final = _sample._rank(combined_tier, order_cols)
            final_sel = _sample._selected_indices(ranked_final, order_cols, m, top_p_pairs)
            result = ranked_final[ranked_final[_sample._QIDX].isin(final_sel)].reset_index(drop=True)
            tracker = _sample._candidate_tracker(result[_sample._QIDX].tolist(), param_keys, param_combos)
            result = result.drop(columns=[_sample._QIDX]).reset_index(drop=True)
            if tracker is not None:
                result = _pd.concat([tracker, result], axis=1)
        else:
            result = _sample._finalize(combined_tier, order_cols, param_keys, param_combos)
        print(flush=True)
        where_label = (f"the full data {tier_name}" if tier["is_full"]
                       else "a larger sample")
        if _sample._print_results_capped(
            f"Results over {where_label} ({len(result)} rows returned)"
            if len(result) <= _sample._ROW_DISPLAY_CAP
            else f"Results over {where_label}",
            result,
        ):
            dumped = _sample._dump_full_result(result)
            if dumped:
                print(f"The full result is stored in {dumped.path} (~{dumped.tokens} tokens, {dumped.lines} lines)", flush=True)
        # Larger-sample stddev (sf>=100 terminal tier): re-rank, reuse the large
        # top-1 primary (100k sub-sample), run the top-1 on the large replicas
        # over their own 100k reservoir sub-sample. No-op on the full tier.
        if not tier["is_full"]:
            try:
                _lqids = combined_tier[_sample._QIDX]
                if order_cols:
                    _lranked = _sample._rank(combined_tier, order_cols)
                    _ltop1 = (int(_lranked[_sample._QIDX].iloc[0])
                              if _lranked is not None and not _lranked.empty
                              else int(_lqids.min()))
                else:
                    _ltop1 = int(_lqids.min())
                _lprimary = (combined_tier[combined_tier[_sample._QIDX] == _ltop1]
                             .drop(columns=[_sample._QIDX]).reset_index(drop=True))
                if _stddev.numeric_columns(_lprimary):
                    _lrep = _stddev.run_top1_subsampled_on_replicas(
                        prefix, parts[_ltop1], _LARGE_SUBSAMPLE, sql_params,
                        memory_limit=memory_limit, threads=threads,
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
        if _sample._is_spill_error(e):
            print(f"\n{_sample._spill_msg('the small sample')}", flush=True)
            return _pd.DataFrame()
        raise
    finally:
        _detach_scratch(conn, scratch)
        for c in to_close:
            with contextlib.suppress(Exception):
                c.close()
        if logger is not None:
            logger.event("loop_end")


# ── install the variant entry points ─────────────────────────────────────────
_sample.run_exec = run_exec
_sample.run_passes = run_passes
