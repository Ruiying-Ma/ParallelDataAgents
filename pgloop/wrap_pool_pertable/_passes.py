"""con.loop for pgloop (PostgreSQL port of wrap_pool_pertable ``run_passes``).

Small pass (on S1): >1 query -> the prefix is materialized into a per-call
scratch schema with its terminal CTE sub-sampled (``_conn.subsample_sizes()``:
10k at sf100, 1k at sf10) and the queries run on the worker pool with the
dynamic per-query timeout; 1 query -> the sub-sampled prefix is inlined and the
query run on the agent's session (no table, no pool, no timeout).

Then ONE escalation tier, as in duckloop: the larger sample (L1) when it exists,
else the full data. Estimate it, ask [Y/N], run the survivors there: several ->
scratch schema on the tier + pool (larger sample: terminal sub-sampled to 100k /
10k, 1-hour per-query safety cap; full data: unsampled, no timeout); one ->
inlined. The top-1 cross-sample stddev runs on the replicas over their own
same-size sub-sample. Every scratch schema is dropped in ``finally``.
"""
from __future__ import annotations

import contextlib

import pandas as _pd

from . import _conn, _estimate, _pool, _rank, _scratch, _sql, _stddev
from ._exec import is_resource_error, resource_msg
from ._ui import (_DISCARD_PREVIEW, _QIDX, _ROW_DISPLAY_CAP, _ask_proceed,
                  _dump_discarded, _dump_full_result, _fmt_dur, _fmt_est,
                  _normalize_order_by, _normalize_top_p, _per_query_timeout,
                  _print_results_capped)

# Per-query cap on the larger-sample pool: a safety net only, not a budget.
_LARGE_TIER_TIMEOUT_S = 3600.0


def _prepare_prefix(control, dbname, prefix, where, n_queries, n_rows):
    """Set up the prefix for one tier pass on session ``control``; returns
    ``(eff_prefix, mat_dur, schema)``. 1 query -> the prefix inlined with its
    terminal sub-sampled to ``n_rows`` (``None`` = unsampled), no table. >1 query
    -> a fresh scratch schema with every CTE materialized (terminal
    sub-sampled while materialized)."""
    if n_queries <= 1:
        return _sql.inline_prefix_subsample(prefix, "", n_rows), 0.0, None
    schema = _scratch.create(control)
    try:
        eff, mat_dur = _scratch.materialize(control, schema, prefix, n_rows, where)
    except Exception:
        _scratch.drop(control, schema)
        raise
    return eff, mat_dur, schema


def _report_discards(discarded, param_keys, param_combos, results_csv, header):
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
    if header:
        print(header, flush=True)
    print(f"{head}: {killed[:_DISCARD_PREVIEW]}", flush=True)
    if n_killed > _DISCARD_PREVIEW:
        dumped_d = _dump_discarded(rows, cols, results_csv)
        where = (f"the full list of {n_killed} discarded candidates "
                 f"is stored in {dumped_d.path} "
                 f"(~{dumped_d.tokens} tokens, {dumped_d.lines} lines)" if dumped_d
                 else f"({n_killed - _DISCARD_PREVIEW} more, not shown)")
        print(f"... and {n_killed - _DISCARD_PREVIEW} more; {where}", flush=True)


def _top1(combined, order_cols):
    qids = combined[_QIDX]
    if order_cols:
        ranked = _rank._rank(combined, order_cols)
        return (int(ranked[_QIDX].iloc[0]) if ranked is not None and not ranked.empty
                else int(qids.min()))
    return int(qids.min())


def run_passes(lc, prefix, chunks, sql_params, logger=None,
               top_k=None, top_p=None, order_by=None,
               param_keys=None, param_combos=None):
    """con.loop on LoopConnection ``lc`` (see module docstring)."""
    conn, tiers = lc._conn, lc._tiers
    m, t = lc._budget()   # the caller's session budget, read at call time
    n_small_rows, n_large_rows = _conn.subsample_sizes()
    trimming_requested = top_k is not None or top_p is not None
    order_cols = None
    top_p_pairs = None
    if trimming_requested:
        if order_by is None:
            raise ValueError(
                "duckloop: top_k / top_p require order_by — pass "
                "order_by=[(column, 'asc'|'desc'), ...].")
        order_cols = _normalize_order_by(order_by)
    elif order_by is not None:
        order_cols = _normalize_order_by(order_by)

    if top_k is not None:
        top_k = float(top_k)
        if not (0 <= top_k < 1):
            raise ValueError(f"duckloop: top_k is a ratio in [0, 1), got {top_k!r}.")
    if top_p is not None:
        top_p_pairs = _normalize_top_p(top_p, order_cols)

    parts = [p for chunk in chunks for p in chunk]
    n_queries = len(parts)
    indexed = _rank._index_chunks(chunks)
    per_q_timeout = _per_query_timeout(n_queries)
    m_top = _rank._topk_m(top_k, n_queries) if top_k is not None else None

    if logger is not None:
        logger.event("loop_start")

    small_db = tiers["small"][0]
    to_close = []
    scratches = []          # (session, schema) to drop in finally
    try:
        # ---- 1. the prefix on the small sample (sub-sampled) ----
        use_pool = n_queries > 1
        eff_sample, mat_dur, schema = _prepare_prefix(
            conn, small_db, prefix, "estimation", n_queries, n_small_rows)
        if schema:
            scratches.append((conn, schema))

        def _run(items, **k):
            if use_pool:
                return _pool.run_pool(small_db, eff_sample, items, sql_params,
                                      mem_bytes=m, threads=t, schema=schema, **k)
            return _pool.run_inline(conn, eff_sample, items, sql_params, **k)

        print("\nEstimating the sweep on a sample...", flush=True)
        discarded = []
        combined, ran, elapsed, per_q, disc0 = _run(
            indexed[:1], total_queries=n_queries, logger=logger, kind="sample")
        discarded += disc0

        if combined is None:
            print(flush=True)
            print(f"All {ran} queries in the first sample batch were killed for "
                  f"exceeding the {per_q_timeout:.3g}s per-query limit -- too "
                  f"expensive to estimate even on the sample, so no results can be "
                  f"produced. Stop.", flush=True)
            _report_discards(discarded, param_keys, param_combos, None, None)
            return _pd.DataFrame()

        # ---- INTERACTION 1: pause after the first batch ----
        rest = indexed[1:]
        if rest:
            print(flush=True)
            _print_results_capped(
                f"Estimated results for the first batch "
                f"({ran} of {n_queries} queries)",
                _rank._finalize(combined, order_cols, param_keys, param_combos))
            avg = elapsed / ran if ran else 0.0
            eta = max(n_queries - ran, 0) * avg
            proceed = _ask_proceed(
                f"Finishing the remaining {n_queries - ran} queries on the sample "
                f"is estimated at ~{_fmt_dur(eta)} (see the ETA column above). "
                f"Proceed with the rest of the estimation pass? [Y/N]: ")
            if not proceed:
                print("Stopping after the first batch; its estimated results "
                      "(shown above) are returned.", flush=True)
                return _rank._finalize(combined, order_cols, param_keys, param_combos)
            print(flush=True)
            df_rest, ran, elapsed, per_q_rest, disc1 = _run(
                rest, total_queries=n_queries, logger=logger, kind="sample",
                start_ran=ran, start_elapsed=elapsed, batch_index_offset=1)
            per_q.update(per_q_rest)
            discarded += disc1
            if df_rest is not None:
                combined = _pd.concat([combined, df_rest], ignore_index=True)

        # ---- sample pass complete: show all results ----
        sample_results = _rank._finalize(combined, order_cols, param_keys, param_combos)
        print(flush=True)
        dumped = None
        if _print_results_capped(f"Estimated results for all {n_queries} queries",
                                 sample_results):
            dumped = _dump_full_result(sample_results)
            if dumped:
                print(f"The full result is stored in {dumped.path} (~{dumped.tokens} "
                      f"tokens, {dumped.lines} lines)", flush=True)
        if discarded:
            print(flush=True)
            _report_discards(discarded, param_keys, param_combos,
                             dumped.path if dumped else None,
                             f"The following candidates were discarded for running "
                             f"longer than {per_q_timeout:.3g}s:")

        if not (tiers["large"] or tiers["full"]):
            print("There is no full database to run on. The estimated results "
                  "(shown above) are returned.", flush=True)
            return sample_results

        # ---- survivors after pass 1: top_k INTERSECT top_p ----
        completed = [i for i in range(n_queries) if i not in set(discarded)]
        if trimming_requested and _rank._one_row_per_query(combined, len(completed)):
            ranked = _rank._rank(combined, order_cols)
            selected = _rank._selected_indices(ranked, order_cols, m_top, top_p_pairs)
            survivors = [i for i in ranked[_QIDX].tolist() if i in selected]
            trimmed = True
        else:
            survivors = completed
            trimmed = False
        if not survivors:
            print("\nNo query survived trimming (top_k / top_p); nothing to "
                  "escalate.", flush=True)
            return combined.iloc[0:0].drop(columns=[_QIDX]).reset_index(drop=True)

        # ---- the ONE escalation tier: the larger sample if any, else full ----
        small_sidecar = _conn.sidecar(small_db)
        if tiers["large"]:
            tier = {"db": tiers["large"][0], "is_full": False,
                    "sidecar": _conn.sidecar(tiers["large"][0]),
                    "where": "larger sample", "target": "a larger sample",
                    "n_rows": n_large_rows, "timeout": _LARGE_TIER_TIMEOUT_S}
        else:
            tier = {"db": tiers["full"], "is_full": True, "sidecar": small_sidecar,
                    "where": "full data", "target": "the full data",
                    "n_rows": None, "timeout": 0}
        n_run = len(survivors)
        n_desc = _rank._survivor_desc(trimmed, top_k, top_p, n_run)
        target = tier["target"]
        named = f"{target} {lc._display}" if tier["is_full"] else target
        tier_conn = _conn.connect_tier(tier["db"], m, t)
        to_close.append(tier_conn)
        _scratch.sweep_orphans(tier_conn)

        # ---- estimate the tier from the small sample, then ask ----
        sizes = _estimate.tier_sizes(small_sidecar, tier["sidecar"], tier["is_full"])
        per_q_est = per_q
        if use_pool and elapsed > 0:
            work = sum(per_q.values()) + len(discarded) * per_q_timeout
            factor = work / elapsed
            if factor > 1:
                per_q_est = {i: v / factor for i, v in per_q.items()}
        full_res = (m, t)
        res_s_q = (_conn.share(m, t, _pool.n_workers(n_queries)) if use_pool
                   else full_res)
        res_f_q = (_conn.share(m, t, _pool.n_workers(n_run)) if n_run > 1
                   else full_res)
        est_total, est_mat, est_query, mat_spill, query_spill = _estimate.estimate_loop(
            conn, tier_conn, parts, survivors, per_q_est, prefix, mat_dur, sizes,
            sql_params, n_rows_s=n_small_rows, n_rows_f=tier["n_rows"],
            inline_s=not use_pool, res_s_mat=full_res, res_s_q=res_s_q,
            res_f_mat=full_res, res_f_q=res_f_q)

        # Cross-sample stddev of the TOP-1 query: primary value reused from the
        # sub-sampled loop; replicas run it over their own same-size sub-sample.
        try:
            top1 = _top1(combined, order_cols)
            primary = (combined[combined[_QIDX] == top1]
                       .drop(columns=[_QIDX]).reset_index(drop=True))
            if _stddev.numeric_columns(primary):
                rep_dfs = _stddev.run_top1_subsampled_on_replicas(
                    prefix, parts[top1], n_small_rows, sql_params,
                    mem_bytes=m, threads=t, dbnames=tiers["small"][1:])
                line = _stddev.format_line(
                    "the top-1 query", [primary] + rep_dfs,
                    ordered=_stddev.is_ordered(parts[top1]))
                if line:
                    print("\n" + line, flush=True)
        except Exception:
            pass

        spill_note = " (possible disk spill)"
        proceed = _ask_proceed(
            f"Running {n_desc} on {named} is estimated at "
            f"{_fmt_est(est_total)} (materialization {_fmt_est(est_mat)}"
            f"{spill_note if mat_spill else ''}, "
            f"query execution {_fmt_est(est_query)}"
            f"{spill_note if query_spill else ''}). "
            f"Proceed to {target}? [Y/N]: ")
        if not proceed:
            print(f"Not proceeding to {target}; the results shown above are "
                  f"returned.", flush=True)
            return sample_results

        # ---- run the pass on the tier ----
        print(f"\nRunning {n_desc} on {named}...", flush=True)
        kind = "full" if tier["is_full"] else "large"
        try:
            eff_t, _mat_t, schema_t = _prepare_prefix(
                tier_conn, tier["db"], prefix, tier["where"], n_run, tier["n_rows"])
            if schema_t:
                scratches.append((tier_conn, schema_t))
            indexed_t = _rank._index_survivors(survivors, parts)
            if schema_t is None:      # single survivor -> inline, no pool
                combined_tier, _r, _e, _pq, disc_tier = _pool.run_inline(
                    tier_conn, eff_t, indexed_t, sql_params, total_queries=n_run,
                    logger=logger, kind=kind)
            else:
                combined_tier, _r, _e, _pq, disc_tier = _pool.run_pool(
                    tier["db"], eff_t, indexed_t, sql_params, total_queries=n_run,
                    mem_bytes=m, threads=t, logger=logger, kind=kind,
                    schema=schema_t, timeout=tier["timeout"])
        except Exception as e:
            if is_resource_error(e):
                where = "the full data" if tier["is_full"] else "the larger sample"
                print(f"\n{resource_msg(e, where)}", flush=True)
                return sample_results
            raise
        if combined_tier is None:
            print("\nEvery surviving query was killed on the larger sample for "
                  "exceeding the per-query limit; the small-sample results (shown "
                  "above) are returned.", flush=True)
            return sample_results

        completed_t = [i for i in survivors if i not in set(disc_tier)]
        if trimmed and _rank._one_row_per_query(combined_tier, len(completed_t)):
            ranked_final = _rank._rank(combined_tier, order_cols)
            final_sel = _rank._selected_indices(ranked_final, order_cols, m_top,
                                                top_p_pairs)
            result = ranked_final[ranked_final[_QIDX].isin(final_sel)].reset_index(drop=True)
            tracker = _rank._candidate_tracker(result[_QIDX].tolist(), param_keys,
                                               param_combos)
            result = result.drop(columns=[_QIDX]).reset_index(drop=True)
            if tracker is not None:
                result = _pd.concat([tracker, result], axis=1)
        else:
            result = _rank._finalize(combined_tier, order_cols, param_keys, param_combos)
        print(flush=True)
        where_label = (f"the full data {lc._display}" if tier["is_full"]
                       else "a larger sample")
        if _print_results_capped(
                f"Results over {where_label} ({len(result)} rows returned)"
                if len(result) <= _ROW_DISPLAY_CAP else f"Results over {where_label}",
                result):
            dumped = _dump_full_result(result)
            if dumped:
                print(f"The full result is stored in {dumped.path} (~{dumped.tokens} "
                      f"tokens, {dumped.lines} lines)", flush=True)
        # Larger-sample stddev: re-rank, reuse the large top-1 primary, run the
        # top-1 on the large replicas over their own sub-sample.
        if not tier["is_full"]:
            try:
                ltop1 = _top1(combined_tier, order_cols)
                lprimary = (combined_tier[combined_tier[_QIDX] == ltop1]
                            .drop(columns=[_QIDX]).reset_index(drop=True))
                if _stddev.numeric_columns(lprimary):
                    lrep = _stddev.run_top1_subsampled_on_replicas(
                        prefix, parts[ltop1], n_large_rows, sql_params,
                        mem_bytes=m, threads=t, dbnames=tiers["large"][1:])
                    lline = _stddev.format_line(
                        "the top-1 query", [lprimary] + lrep,
                        ordered=_stddev.is_ordered(parts[ltop1]), sample_word="larger")
                    if lline:
                        print("\n" + lline, flush=True)
            except Exception:
                pass
        return result
    except Exception as e:
        if is_resource_error(e):
            print(f"\n{resource_msg(e, 'the small sample')}", flush=True)
            return _pd.DataFrame()
        raise
    finally:
        for sess, sch in scratches:
            _scratch.drop(sess, sch)
        with contextlib.suppress(Exception):
            conn.execute("RESET search_path")
        for c in to_close:
            _conn.close_quietly(c)
        if logger is not None:
            logger.event("loop_end")
