"""Tier time estimates for pgloop: ``tf = ts * Cf / Cs``.

``Cs`` / ``Cf`` are PostgreSQL's own planner ``Total Cost`` (plain
``EXPLAIN (FORMAT JSON)``, nothing executed) of the statement on the tier that
ran (Es) and on the tier about to run (Ef). The cost already includes CPU, I/O
and the planner's spill I/O. Each side is planned on a session set to the
budget that side actually ran / will run with (``res_s`` / ``res_f``), so the
plan costed is the plan executed. The spill flag is the planner's per-operator
prediction on the Ef plan (``_spill``).

Order of attempts (duckloop's): plan-cost ratio -> product-of-ratios fallback
over the sidecar row counts -> ``None`` (shown as ``n/a``).
"""
from __future__ import annotations

import contextlib
import json
import math

from psycopg import ClientCursor as _ClientCursor

from . import _conn, _spill, _sql

# Max survivors to cost with EXPLAIN in a loop estimate (duckloop: MAX_EXPLAIN).
MAX_EXPLAIN = 100


# ── EXPLAIN ──────────────────────────────────────────────────────────────────
def explain(conn, sql, params=None):
    """The root ``Plan`` dict of ``EXPLAIN (FORMAT JSON) sql`` (not executed).
    Parameters are bound client-side so the planner sees the actual values."""
    stmt = "EXPLAIN (FORMAT JSON) " + sql.rstrip().rstrip(";")
    params = _conn.params_or_none(params)
    if params is not None:
        cur = _ClientCursor(conn)
        try:
            cur.execute(stmt, params)
            doc = cur.fetchone()[0]
        finally:
            cur.close()
    else:
        doc = conn.execute(stmt).fetchone()[0]
    if isinstance(doc, str):
        doc = json.loads(doc)
    return doc[0]["Plan"]


def _is_cte_initplan(node):
    return (node.get("Parent Relationship") == "InitPlan"
            and str(node.get("Subplan Name", "")).startswith("CTE "))


def _cte_cost(node):
    """Total cost of the CTE InitPlans under ``node`` (not descending into one)."""
    total = 0.0
    for ch in node.get("Plans") or []:
        if _is_cte_initplan(ch):
            total += float(ch.get("Total Cost") or 0.0)
        else:
            total += _cte_cost(ch)
    return total


def query_cost(plan):
    """Cost of a statement's own work, excluding its ``WITH .. AS MATERIALIZED``
    CTEs (each planned as a separate InitPlan whose cost the root includes)."""
    return float(plan["Total Cost"]) - _cte_cost(plan)


@contextlib.contextmanager
def _at(conn, res):
    """Plan on ``conn`` at budget ``res`` = ``(mem_bytes, threads)`` (as-is if
    ``res`` is None)."""
    if res is None:
        yield conn
    else:
        with _conn.budget(conn, *res):
            yield conn


def spill_ctx(conn):
    """The ``_spill.Ctx`` of a session: its memory / parallel settings plus a
    (cached) relation-size oracle -- the planner sizes a parallel scan from the
    relation's CURRENT number of blocks and its ``parallel_workers`` reloption."""
    st = dict(conn.execute(
        "SELECT name, setting FROM pg_settings WHERE name = ANY(%s)",
        [["work_mem", "hash_mem_multiplier", "parallel_leader_participation",
          "max_parallel_workers_per_gather", "min_parallel_table_scan_size",
          "enable_parallel_append"]]).fetchall())
    cache = {}

    def rel_info(relname):
        if not relname:
            return None
        if relname not in cache:
            try:
                cache[relname] = conn.execute(
                    "SELECT pg_relation_size(c.oid, 'main') / "
                    "current_setting('block_size')::int, "
                    "coalesce((SELECT option_value::int FROM "
                    "pg_options_to_table(c.reloptions) "
                    "WHERE option_name = 'parallel_workers'), -1) "
                    "FROM pg_class c WHERE c.oid = to_regclass(%s)",
                    [_sql.qident(relname)]).fetchone()
            except Exception:
                cache[relname] = None
        return cache[relname]

    return _spill.Ctx(
        int(st["work_mem"]), float(st["hash_mem_multiplier"]),
        leader_participation=st["parallel_leader_participation"] == "on",
        max_workers_per_gather=int(st["max_parallel_workers_per_gather"]),
        min_parallel_table_scan_size=int(st["min_parallel_table_scan_size"]),
        enable_parallel_append=st["enable_parallel_append"] == "on",
        rel_info=rel_info)


def _spill_of(conn, plan, skip=None):
    return _spill.plan_spills(plan, spill_ctx(conn), skip=skip)[0]


# ── product-of-ratios fallback (duckloop _scale_factor) ──────────────────────
def tier_sizes(es_sidecar, ef_sidecar, ef_is_full):
    """Row counts for an estimate whose Es side is ``es_sidecar``'s SAMPLE tier
    and whose Ef side is ``ef_sidecar``'s SAMPLE tier (a larger sample) or its
    FULL tier. (duckloop ``_tier_sizes``.)"""
    if not es_sidecar or not ef_sidecar:
        return None
    return {
        "sample": es_sidecar.get("sample"),
        "full": ef_sidecar.get("full") if ef_is_full else ef_sidecar.get("sample"),
    }


def _mogrify(conn, sql, params):
    params = _conn.params_or_none(params)
    if params is None:
        return sql
    cur = _ClientCursor(conn)
    try:
        return cur.mogrify(sql, params)
    finally:
        cur.close()


def scale_factor(sql, sample_sizes, full_sizes, extra_ratios=None):
    """Full/sample time scale of ``sql``: per joined table group, the product of
    the tables' sample/full row ratios; the scale is 1 / the smallest group
    ratio. Tables absent from the sizes (CTE names, ...) are ignored; ``1.0``
    when nothing matches. (duckloop ``_scale_factor``.)"""
    extra_ratios = extra_ratios or {}
    try:
        groups = _sql.table_groups(sql)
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


def _counts(sizes):
    s = {k: int(v) for k, v in ((sizes or {}).get("sample") or {}).items()}
    f = {k: int(v) for k, v in ((sizes or {}).get("full") or {}).items()}
    return s, f


# ── con.execute ──────────────────────────────────────────────────────────────
def estimate_exec(es_conn, ef_conn, sql, ts, params=None, sizes=None, *,
                  full_sql=None, res_s=None, res_f=None):
    """``(tf, spill)`` for ``sql`` measured on Es in ``ts`` seconds, run on Ef.
    ``full_sql``: the statement Ef will run when it differs from Es's (e.g. a
    10k vs 100k sub-sample). ``(None, False)`` if no estimate is possible."""
    try:
        with _at(es_conn, res_s):
            cs = float(explain(es_conn, sql, params)["Total Cost"])
        with _at(ef_conn, res_f):
            pf = explain(ef_conn, full_sql or sql, params)
            spill = _spill_of(ef_conn, pf)
        cf = float(pf["Total Cost"])
        if cs > 0 and cf > 0 and math.isfinite(cs) and math.isfinite(cf):
            tf = ts * cf / cs
            if math.isfinite(tf) and tf >= 0:
                return tf, spill
    except Exception:
        pass
    try:
        s, f = _counts(sizes)
        if s and f:
            return ts * scale_factor(_mogrify(es_conn, sql, params), s, f), False
    except Exception:
        pass
    return None, False


# ── con.loop ─────────────────────────────────────────────────────────────────
def estimate_loop(es_conn, ef_conn, parts, survivor_idx, per_q, prefix, mat_dur,
                  sizes, params, *, n_rows_s, n_rows_f, inline_s,
                  res_s_mat, res_s_q, res_f_mat, res_f_q):
    """Two-phase loop estimate ``(total, est_mat, est_query, mat_spill,
    query_spill)`` (duckloop ``_estimate_loop_between`` + ``estimate_loop_time``).

    * inlined -> inlined (1 query on Es): the whole inlined statement is one
      query, estimated like con.execute.
    * pooled: phase 1 (materialization) scales ``mat_dur`` by the cost of the
      FULL (unsampled) terminal body on each side -- as duckloop -- at the
      control session's full budget;
      phase 2 (queries) takes, for up to ``MAX_EXPLAIN`` survivors, the cost of
      the query itself over ``WITH T AS MATERIALIZED (terminal) q`` (CTE
      InitPlans excluded) at the per-worker budget, and scales the survivors'
      total sample time by the mean Cf/Cs.
    * pooled -> inlined (1 survivor): same estimate reported as mat=0,
      query=mat+query.
    Falls back to the product-of-ratios estimate."""
    tb = _sql.terminal_body(prefix)
    survivors = list(survivor_idx)
    inline_f = len(survivors) == 1
    if tb:
        name, body = tb
        try:
            if inline_s:
                i = survivors[0]
                q = _sql.wrap(i, parts[i])
                head_s = _sql.inline_prefix_subsample(prefix, "", n_rows_s)
                head_f = _sql.inline_prefix_subsample(prefix, "", n_rows_f)
                est, spill = estimate_exec(
                    es_conn, ef_conn, head_s + q, per_q.get(i, 0.0), params,
                    sizes, full_sql=head_f + q, res_s=res_s_mat, res_f=res_f_mat)
                if est is not None:
                    return est, 0.0, est, False, spill
            else:
                result = _loop_phases(es_conn, ef_conn, parts, survivors, per_q,
                                      prefix, body, mat_dur, params,
                                      n_rows_s, n_rows_f,
                                      res_s_mat, res_s_q, res_f_mat, res_f_q)
                if result is not None:
                    total, est_mat, est_query, mat_spill, query_spill = result
                    if inline_f:
                        return total, 0.0, total, False, (mat_spill or query_spill)
                    return result
        except Exception:
            pass
    # fallback: product-of-ratios on the self-contained body for the prefix scale
    try:
        s, f = _counts(sizes)
        if not (s and f):
            return None, None, None, False, False
        est_mat, extra_ratios = 0.0, {}
        if tb:
            name, body = tb
            pf = scale_factor(body, s, f)
            est_mat = (mat_dur or 0.0) * pf
            extra_ratios[name] = (1.0 / pf) if pf > 0 else 1.0
        est_query = sum(
            per_q.get(i, 0.0) * scale_factor(_mogrify(es_conn, parts[i], params),
                                             s, f, extra_ratios)
            for i in survivors)
    except Exception:
        return None, None, None, False, False
    if inline_f:
        return est_mat + est_query, 0.0, est_mat + est_query, False, False
    return est_mat + est_query, est_mat, est_query, False, False


def _loop_phases(es_conn, ef_conn, parts, survivors, per_q, prefix, body, mat_dur,
                 params, n_rows_s, n_rows_f, res_s_mat, res_s_q, res_f_mat, res_f_q):
    """Pooled two-phase estimate, or ``None`` on failure."""
    # ---- phase 1: materialization ----
    # As duckloop's estimate_loop_time: phase 1 always costs the FULL
    # (unsampled) terminal body on both sides; the sub-sampled bodies are used
    # only in phase 2.
    with _at(es_conn, res_s_mat):
        cs = float(explain(es_conn, body)["Total Cost"])
    with _at(ef_conn, res_f_mat):
        pf = explain(ef_conn, body)
        mat_spill = _spill_of(ef_conn, pf)
    cf = float(pf["Total Cost"])
    if not (cs > 0 and cf > 0):
        return None
    est_mat = (mat_dur or 0.0) * cf / cs
    if not survivors:
        return est_mat, est_mat, 0.0, mat_spill, False

    # ---- phase 2: per-query scale over the materialized terminal ----
    scales, query_spill = [], False
    costed = survivors[:MAX_EXPLAIN]
    with _at(es_conn, res_s_q):
        es_costs = {}
        for i in costed:
            qs = _sql.inline_prefix_subsample(prefix, _sql.wrap(i, parts[i]), n_rows_s)
            es_costs[i] = query_cost(explain(es_conn, qs, params))
    with _at(ef_conn, res_f_q):
        for i in costed:
            qf = _sql.inline_prefix_subsample(prefix, _sql.wrap(i, parts[i]), n_rows_f)
            plan_f = explain(ef_conn, qf, params)
            ef_q = query_cost(plan_f)
            if _spill_of(ef_conn, plan_f, skip=_is_cte_initplan):
                query_spill = True
            es_q = es_costs[i]
            if es_q > 0 and math.isfinite(es_q) and math.isfinite(ef_q):
                scales.append(ef_q / es_q)
    if not scales:
        return None
    est_query = (sum(scales) / len(scales)) * sum(per_q.get(i, 0.0) for i in survivors)
    total = est_mat + est_query
    if not math.isfinite(total):
        return None
    return total, est_mat, est_query, mat_spill, query_spill
