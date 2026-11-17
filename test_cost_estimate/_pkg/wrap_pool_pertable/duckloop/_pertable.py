"""wrap_pool_pertable overrides for ``con.execute`` / ``con.loop``.

Reuses EVERY helper from wrap_pool's ``_sample`` (materialize/pool/estimate/
print/finalize/trim/escalate); only the two orchestration entry points differ:

* ``run_exec`` (con.execute): run S1..S5 (primary + replicas) at an EQUAL
  ceil(budget/5) — the primary's read-write handle is throttled to /5 for the
  run and restored afterwards; replicas run read-only at /5 (share=#reps+1),
  overlapping the primary. Same for the larger tier L1..L5. The full-data tier
  keeps full budget.

* ``run_passes`` (con.loop): materialize the prefix as a REGULAR table then
  reservoir-SUB-sample the terminal CTE to 10k rows (small) / 100k rows (large)
  and loop over that; the top-1 stddev runs on the replicas over THEIR OWN
  same-size reservoir sub-sample (apples-to-apples), budget split across the
  replicas (÷4).

Importing this module monkeypatches ``_sample.run_exec`` / ``_sample.run_passes``
so ``LoopConnection.execute`` and ``_loop.loop`` (which call ``_sample.*``) use
these versions without further wiring.
"""
from __future__ import annotations

import contextlib
import time
from pathlib import Path

import duckdb

from . import _materialize, _sample, _stddev

_pd = _sample._pd

# Reservoir row targets for the con.loop prefix sub-sample, per tier.
_SMALL_SUBSAMPLE = 10_000
_LARGE_SUBSAMPLE = 100_000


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


def _open_rw_sample(path, threads, memory_limit):
    """Open a (writable) sample database READ-WRITE for the pooled loop — the
    larger-sample tier materializes a REGULAR prefix table + sub-sample, exactly
    like the small sample, so it must be writable (``_open_full_connection`` opens
    read-only, which is right only for the immutable full-data tier). Spilling is
    forbidden; the progress bar is silenced."""
    con = duckdb.connect(str(path), read_only=False)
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


def _subsample_terminal(conn, prefix, n_rows):
    """After the prefix's CTE(s) are materialized as REGULAR tables, replace the
    terminal CTE table with a reservoir sub-sample of ``n_rows`` rows (so the
    pooled loop runs over a small, fixed-size draw of the prefix). Returns the
    extra elapsed seconds. No-op for a non-CTE / empty prefix."""
    ctes = _materialize.parse_ctes(conn, prefix)
    if not ctes:
        return 0.0
    term = ctes[-1][0]
    t0 = time.perf_counter()
    conn.execute(
        f'CREATE OR REPLACE TABLE "{term}" AS '
        f'SELECT * FROM "{term}" USING SAMPLE reservoir({int(n_rows)} ROWS)')
    dur = time.perf_counter() - t0
    return dur


def _run_survivor_pool(conn, prefix, run_indices, parts, sql_params, *,
                       logger, kind, where, n_rows):
    """Larger-tier analog of wrap_pool's ``_run_survivor_batches``, but symmetric
    with the small pass: materialize the prefix as a REGULAR table, reservoir
    sub-sample the terminal CTE to ``n_rows``, and loop the survivors via the
    worker pool. Returns ``(combined_or_None, per_q, mat_dur, discarded)``."""
    eff, mat_dur = _sample._materialize_pool(conn, prefix, where)
    mat_dur += _subsample_terminal(conn, prefix, n_rows)
    indexed = _sample._index_survivors(run_indices, parts)
    combined, _ran, _elapsed, per_q, discarded = _sample._run_pool(
        conn, eff, indexed, sql_params, total_queries=len(run_indices),
        logger=logger, kind=kind,
    )
    return combined, per_q, mat_dur, discarded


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
        for tier in tiers:
            tier_conn = _sample._open_full_connection(
                tier["path"], threads, memory_limit, forbid_spill=True)
            to_close.append(tier_conn)
            tier_name = Path(tier["path"]).name
            target = "the full data" if tier["is_full"] else "a larger sample"
            named = f"{target} {tier_name}" if tier["is_full"] else target
            sizes = _sample._tier_sizes(prev_sidecar, tier["sidecar"], tier["is_full"])
            est, est_spill = _sample._estimate_exec_between(
                prev_conn, tier_conn, query, prev_ts, sizes)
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
    try:
        sample_path = _sample._database_path(conn)

        # ---- 1. materialize the prefix on the sample, then sub-sample to 10k ----
        # Variant: ALWAYS materialize the prefix as a REGULAR table + reservoir
        # sub-sample + run via the pool, even for a single query — so a
        # single-query con.loop sub-samples exactly like a multi-candidate sweep
        # (wrap_pool's n_queries==1 inline path would skip the sub-sample).
        use_pool = True
        eff_sample, mat_dur = _sample._materialize_pool(conn, prefix, where="estimation")
        mat_dur += _subsample_terminal(conn, prefix, _SMALL_SUBSAMPLE)
        _run = _sample._run_pool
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
        # The larger-sample tier loops over a REGULAR sub-sample table (pool), so
        # it must be opened READ-WRITE; only the immutable full-data tier stays
        # read-only. (This variant is sf100-only, so the tier is always the larger
        # sample — the read-only branch is a sf<100 safety fallback.)
        if tier["is_full"]:
            tier_conn = _sample._open_full_connection(
                tier["path"], threads, memory_limit, forbid_spill=True)
        else:
            tier_conn = _open_rw_sample(tier["path"], threads, memory_limit)
        to_close.append(tier_conn)

        # ---- estimate the tier from the small sample, then ask ----
        sizes = _sample._tier_sizes(small_sidecar, tier["sidecar"], tier["is_full"])
        per_q_est = per_q
        if use_pool and elapsed > 0:
            work = sum(per_q.values()) + len(discarded) * per_q_timeout
            factor = work / elapsed
            if factor > 1:
                per_q_est = {i: t / factor for i, t in per_q.items()}
        est_total, est_mat, est_query, mat_spill, query_spill = _sample._estimate_loop_between(
            sample_conn, tier_conn, parts, survivors, per_q_est, prefix, mat_dur, sizes,
        )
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
        for c in to_close:
            with contextlib.suppress(Exception):
                c.close()
        if logger is not None:
            logger.event("loop_end")


# ── install the variant entry points ─────────────────────────────────────────
_sample.run_exec = run_exec
_sample.run_passes = run_passes
