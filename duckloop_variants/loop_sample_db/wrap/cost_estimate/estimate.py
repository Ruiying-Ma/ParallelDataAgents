"""Plan-level estimate and the public entry points.

``plan_estimate`` combines per-operator work into a single roofline number
``max(W_cpu / p, W_io)`` (both in c_mem units; W_io = spilled bytes * c_io).
``estimate_exec_time`` keeps the ratio model ``tf = ts * Ef / Es`` — the absolute
c_mem unit cancels, so only the *relative* work of full vs sample matters.
``estimate_loop_time`` is delegated to the backup ``_plan_cost`` for now.
"""
from __future__ import annotations

import math

from . import plan, sidecar, config
from . import operators
from .constants import MAX_EXPLAIN
from .context import Context


def plan_estimate(tree, ctx):
    """Return ``(cost, spilled)`` for one plan side.

    ``cost = max(W_cpu / threads, W_io)``; ``spilled`` is the set of breaker
    tags ('agg' / 'join' / 'sort' / 'materialize') whose footprint exceeded M."""
    w_cpu = 0.0
    w_io = 0.0
    spilled = set()
    c_io = ctx.consts.c_io
    for node in plan.walk(tree):
        if not plan.op_name(node):
            continue
        for role in operators.roles_of(node):
            w_cpu += operators.work_count(node, ctx, role)
            if role == operators.SINK:
                extra_cpu, io_bytes = operators.spill_cost(node, ctx)
                w_cpu += extra_cpu
                w_io += io_bytes * c_io
                if extra_cpu > 0 or io_bytes > 0:
                    tag = operators.sink_tag(node)
                    if tag:
                        spilled.add(tag)
    cost = max(w_cpu / max(ctx.threads, 1), w_io)
    return cost, spilled


def _contexts(sample_conn, sizes, budget):
    """Build per-side stat maps and hardware oracles shared by both sides."""
    wmap = sidecar.flatten(sizes.get("width"))
    ndv_s = sidecar.flatten(sizes.get("sample_ndv"))
    ndv_f = sidecar.flatten(sizes.get("full_ndv"))
    rows_s = sidecar.row_counts(sizes.get("sample"))
    rows_f = sidecar.row_counts(sizes.get("full"))
    p = config.thread_count(sample_conn)
    return wmap, ndv_s, ndv_f, rows_s, rows_f, p


def estimate_exec_time(sample_conn, full_conn, sql, ts, sizes, budget,
                       full_sql=None, budget_f=None, threads_s=None,
                       threads_f=None):
    """Full-data time for a standalone query: ``(tf, spilled)`` with
    ``tf = ts * Ef / Es``. ``spilled`` is True if the FULL plan overflows M on any
    breaker. ``(None, False)`` on any failure (missing NDV, degenerate cost).

    ``full_sql`` (optional): the statement to cost on the Ef side when it differs
    from what ran on the Es side (e.g. a 100k vs 10k reservoir sub-sample);
    default = ``sql`` (unchanged behavior).

    Per-side resources (optional): ``budget`` / ``threads_s`` are what the Es run
    actually had, ``budget_f`` / ``threads_f`` what the Ef run will have (e.g. a
    sample run at 1/5 of the budget vs the full run at the whole budget). Each
    defaults to the shared ``budget`` / the sample connection's thread count."""
    if sizes is None or not sizes.get("full_ndv"):
        return None, False
    try:
        gcols = plan.group_columns(sample_conn, sql)
        dcol = plan.distinct_agg_column(sample_conn, sql)
        wmap, ndv_s, ndv_f, rows_s, rows_f, p = _contexts(
            sample_conn, sizes, budget)
        p_s = max(int(threads_s), 1) if threads_s else p
        p_f = max(int(threads_f), 1) if threads_f else p
        b_f = budget_f if budget_f is not None else budget
        ctx_s = Context(ndv_s, wmap, rows_s, budget, p_s, group_cols=gcols,
                        dcol=dcol, dcol_ndv=(ndv_s.get(dcol, 0) if dcol else 0))
        ctx_f = Context(ndv_f, wmap, rows_f, b_f, p_f, group_cols=gcols,
                        dcol=dcol, dcol_ndv=(ndv_f.get(dcol, 0) if dcol else 0))
        es, _ = plan_estimate(plan.explain_tree(sample_conn, sql), ctx_s)
        ef, ef_ops = plan_estimate(
            plan.explain_tree(full_conn, full_sql or sql), ctx_f)
    except Exception:
        return None, False
    if not (es > 0 and ef > 0 and math.isfinite(es) and math.isfinite(ef)):
        return None, False
    tf = ts * ef / es
    if not (math.isfinite(tf) and tf >= 0):
        return None, False
    return tf, bool(ef_ops)


def estimate_loop_time(sample_conn, full_conn, parts, survivor_idx, per_q,
                       cte_name, cte_body, mat_dur, sizes, budget,
                       query_body_s=None, query_body_f=None):
    """Two-phase materialize-then-loop estimate, in the simple model.

    Returns ``(total, est_mat, est_query, mat_spill, query_spill)`` — three time
    components (seconds) plus two spill flags — or an all-None/False tuple on
    failure.

    Phase 1 (materialize): ``est_mat = estimate_exec_time(CTAS)`` where the SQL is
    ``CREATE TABLE base AS (body)``. The CREATE_TABLE_AS sink is a MATERIALIZE
    breaker, so the estimate already carries both the body's CPU and the write's
    I/O (on spill).

    Phase 2 (query): for each of the first ``MAX_EXPLAIN`` survivors ``q``, build
    ``q' = WITH base AS (body) q``, plan it with CTE inlining / filter-pushdown
    DISABLED (so ``q`` is a clean subtree that scans ``base`` via CTE_SCAN),
    extract ``q``'s sub-plan, and take its full/sample scale
    ``a_q = Ef_q / Es_q``. The mean scale times the survivors' total sample query
    time is ``est_query``. The disabled optimizers are restored afterward.

    ``query_body_s`` / ``query_body_f`` (optional): the terminal CTE body the LOOP
    actually reads on each side (e.g. reservoir-sub-sampled to 10k / 100k rows).
    Phase 1 always costs the full ``cte_body``; phase 2 uses these when given,
    else ``cte_body`` (unchanged behavior)."""
    if sizes is None or not sizes.get("full_ndv"):
        return None, None, None, False, False
    try:
        # ---- Phase 1: materialization via estimate_exec_time on the CTAS ----
        ctas = f'CREATE OR REPLACE TEMP TABLE "{cte_name}" AS ({cte_body})'
        est_mat, mat_spill = estimate_exec_time(
            sample_conn, full_conn, ctas, mat_dur or 0.0, sizes, budget)
        if est_mat is None:
            return None, None, None, False, False

        survivors = list(survivor_idx)
        if not survivors:
            return est_mat, est_mat, 0.0, mat_spill, False

        # ---- Phase 2: per-query full/sample scale from q extracted from q' ----
        wmap, ndv_s, ndv_f, rows_s, rows_f, p = _contexts(
            sample_conn, sizes, budget)
        costed = survivors[:MAX_EXPLAIN]
        scales = []
        query_spill = False

        prev_s = plan.get_disabled_optimizers(sample_conn)
        prev_f = plan.get_disabled_optimizers(full_conn)
        try:
            plan.set_disabled_optimizers(sample_conn, plan.CTE_DISABLE)
            plan.set_disabled_optimizers(full_conn, plan.CTE_DISABLE)
            for i in costed:
                q = parts[i]
                qp_s = f'WITH "{cte_name}" AS ({query_body_s or cte_body}) {q}'
                qp_f = f'WITH "{cte_name}" AS ({query_body_f or cte_body}) {q}'
                gcols = plan.group_columns(sample_conn, q)
                dcol = plan.distinct_agg_column(sample_conn, q)
                ctx_s = Context(ndv_s, wmap, rows_s, budget, p, group_cols=gcols,
                                dcol=dcol,
                                dcol_ndv=(ndv_s.get(dcol, 0) if dcol else 0))
                ctx_f = Context(ndv_f, wmap, rows_f, budget, p, group_cols=gcols,
                                dcol=dcol,
                                dcol_ndv=(ndv_f.get(dcol, 0) if dcol else 0))
                q_tree_s = plan.extract_query_from_cte_plan(
                    plan.explain_tree(sample_conn, qp_s))
                q_tree_f = plan.extract_query_from_cte_plan(
                    plan.explain_tree(full_conn, qp_f))
                es_q, _ = plan_estimate(q_tree_s, ctx_s)
                ef_q, ef_ops = plan_estimate(q_tree_f, ctx_f)
                # q_tree_f is the query's OWN sub-plan (the CTE body was cut out
                # by extract_query_from_cte_plan), so any breaker that spills
                # here -- agg, join, sort or materialize -- is a query-phase spill.
                if ef_ops:
                    query_spill = True
                if (es_q > 0 and math.isfinite(es_q) and math.isfinite(ef_q)):
                    scales.append(ef_q / es_q)
        finally:
            plan.set_disabled_optimizers(sample_conn, prev_s)
            plan.set_disabled_optimizers(full_conn, prev_f)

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
