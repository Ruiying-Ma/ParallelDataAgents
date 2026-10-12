"""con.execute for pgloop (PostgreSQL port of wrap_pool_pertable ``run_exec``).

1. Run the query on S1..S5 concurrently, each at ``ceil(budget / #samples)``:
   the primary S1 on the agent's own session (temporarily throttled, restored
   afterwards), the replicas on their own sessions. Show S1's result and the
   cross-sample stddev.
2. For each next tier -- the larger sample (L1..L5, same equal split), then the
   full data (whole budget) -- estimate its time from the tier just run, ask
   [Y/N], run it.
Each estimate plans the Es side at the budget it RAN with and the Ef side at
the budget it WILL run with. Returns an ``_ExecResult`` of the last tier run.

The tiers run as a chain (``_speculate.run_chain``): from the first [Y/N] prompt
on, every remaining step (each tier's run, results and next estimate, up to the
full-data run) runs in the background while the agent decides, as if each
prompt were answered yes; the agent sees each part only after its yes. A chain
stopped by the speculation budget keeps the replica queries that already
finished; the primary query (one SQL statement cannot be paused) runs again.
"""
from __future__ import annotations

import contextlib
import re
import time
import types

from . import _conn, _estimate, _speculate, _stddev
from ._ui import (_ExecResult, _ask_proceed, _dump_full_result, _fmt_dur,
                  _fmt_est, _print_results_capped)

# Out-of-resources failures, reported to the caller (the previous tier's results
# are returned): 53200 out_of_memory; 53400 configuration_limit_exceeded raised by
# temp_file_limit (a PER-QUERY cap on disk spill); 53100 disk_full (the server's
# disk, shared by all queries). Any other 53400 is re-raised as a normal error.
_TEMP_LIMIT_RE = re.compile(r"temp_file_limit \((\d+)kB\)")


def is_resource_error(exc):
    state = getattr(exc, "sqlstate", None)
    if state in ("53200", "53100"):
        return True
    return state == "53400" and "temp_file_limit" in str(exc)


def _fmt_kb(kb):
    """PostgreSQL's unit style for a kB value: the largest exact unit."""
    for unit, size in (("TB", 1024 ** 3), ("GB", 1024 ** 2), ("MB", 1024)):
        if kb % size == 0:
            return f"{kb // size}{unit}"
    return f"{kb}kB"


def resource_msg(exc, where):
    state = getattr(exc, "sqlstate", None)
    if state == "53200":
        return f"Out of memory on {where}."
    if state == "53100":
        return f"Ran out of server disk space while spilling on {where}."
    m = _TEMP_LIMIT_RE.search(str(exc))
    limit = _fmt_kb(int(m.group(1))) if m else "temp_file_limit"
    return f"Spilled more than the {limit} per-query disk limit on {where}."


def _print_df(title, df):
    if _print_results_capped(title, df):
        dumped = _dump_full_result(df)
        if dumped:
            print(f"The full result is stored in {dumped.path} (~{dumped.tokens} "
                  f"tokens, {dumped.lines} lines)", flush=True)


def run_exec(lc, query, parameters=None, *, logger=None):
    """Interactive single-query execute on LoopConnection ``lc``."""
    conn, tiers = lc._conn, lc._tiers
    m, t = lc._budget()   # the caller's session budget, read at call time
    params = _conn.params_or_none(parameters)
    small = tiers["small"]
    share_small = max(1, len(small))
    res_small = _conn.share(m, t, share_small)

    # Replicas start UP FRONT (overlap the primary), each at the equal share.
    repl = _stddev.ReplicaExecRunner(query, params, m, t, small[1:],
                                     share=share_small)
    if logger is not None:
        logger.event("exec_start", kind="sample")
    t0 = time.perf_counter()
    try:
        with _conn.budget(conn, *res_small):
            cur = conn.execute(query, params)
            sample_df = _conn.fetch_df(cur)
        if sample_df is None:
            repl.close()
            if logger is not None:
                logger.event("exec_end", kind="sample")
            return _ExecResult(None)
    except Exception as e:
        repl.close()
        if is_resource_error(e):
            print(f"\n{resource_msg(e, 'the small sample')}", flush=True)
            return _ExecResult(None)
        raise
    dur = time.perf_counter() - t0
    if logger is not None:
        logger.event("exec_end", kind="sample")

    print(flush=True)
    _print_df("Estimated query results (estimated on a sample)", sample_df)

    small_sidecar = _conn.sidecar(small[0])
    plan = []
    if tiers["large"] and tiers["full"]:
        plan.append({"db": tiers["large"][0], "replicas": tiers["large"][1:],
                     "share": len(tiers["large"]), "is_full": False,
                     "sidecar": _conn.sidecar(tiers["large"][0])})
    if tiers["full"]:
        plan.append({"db": tiers["full"], "replicas": [], "share": 1,
                     "is_full": True,
                     "sidecar": plan[-1]["sidecar"] if plan else small_sidecar})
    if not plan:
        repl.close()
        print("There is no full database to run on. The estimated result "
              "(shown above) is returned.", flush=True)
        return _ExecResult(sample_df)

    # Cross-sample stddev on the small pass (primary + replicas, equal budget).
    try:
        line = _stddev.format_line("this query", [sample_df] + repl.results(),
                                   ordered=_stddev.is_ordered(query))
        if line:
            print("\n" + line, flush=True)
    except Exception:
        repl.close()

    # The tiers as a chain of steps (``_speculate.run_chain``): per tier, the
    # estimate (ending in its [Y/N] prompt), the run, and its results. The first
    # estimate runs live; from its prompt on, every remaining step -- including
    # the full-data run -- runs in the background while the agent decides.
    to_close = []
    # Es side of the first estimate: the agent's session planned at the equal
    # share it ran with (it is back at the whole budget now).
    P = types.SimpleNamespace(conn=conn, res=res_small, ts=dur, df=sample_df,
                              sidecar=small_sidecar, name="the estimation")

    def _steps(tier):
        target = "the full data" if tier["is_full"] else "a larger sample"
        named = f"{target} {lc._display}" if tier["is_full"] else target
        kind = "full" if tier["is_full"] else "large"
        T = {"conn": None, "stage": None, "st": None}

        def s_estimate(ctl):
            if T["conn"] is None:
                T["conn"] = _conn.connect_tier(tier["db"], *_conn.share(m, t, tier["share"]))
                to_close.append(T["conn"])
                T["stage"] = _tier_stage(tier, T["conn"], query, params, m, t, kind,
                                         logger)
            sizes = _estimate.tier_sizes(P.sidecar, tier["sidecar"], tier["is_full"])
            with _speculate.interruptible(ctl, T["conn"].cancel_safe):
                est, est_spill = _estimate.estimate_exec(
                    P.conn, T["conn"], query, P.ts, params, sizes,
                    res_s=P.res, res_f=None)
            _speculate.check(ctl)    # a stop may have cut an EXPLAIN: estimate again
            prev_df = P.df

            def on_no():
                print(f"Not proceeding to {target}; the results shown above are "
                      f"returned.", flush=True)
                return _ExecResult(prev_df)

            return _speculate.Prompt(
                f"Elapsed on {P.name}: {_fmt_dur(P.ts)}. Estimated time on "
                f"{named}: {_fmt_est(est)}"
                f"{' (possible disk spill)' if est_spill else ''}. "
                f"Proceed to run this query on {target}? [Y/N]: ",
                on_no, label=f"exec_{kind}")

        def s_run(ctl):
            try:
                T["st"] = T["stage"](ctl)
            except _speculate.Stopped:
                raise
            except Exception as e:
                if is_resource_error(e):
                    where = "the full data" if tier["is_full"] else "the larger sample"
                    print(f"\n{resource_msg(e, where)}", flush=True)
                    return _speculate.Done(_ExecResult(P.df))
                raise
            return _speculate.NEXT

        def s_print(ctl):
            st = T["st"]
            tier_df, tier_dur = st["df"], st["dur"]
            print(flush=True)
            if tier["is_full"]:
                n = len(tier_df) if tier_df is not None else 0
                _print_df(f"Query results on the full data {lc._display} ({n} rows)"
                          if n <= _print_cap() else
                          f"Query results on the full data {lc._display}", tier_df)
                print(f"Elapsed on {target}: {_fmt_dur(tier_dur)}.", flush=True)
                next_prev_name = target
            else:
                _print_df("Estimated query results (estimated on a larger sample)",
                          tier_df)
                try:
                    reps = [st["reps"][d] for d in tier["replicas"]
                            if st["reps"].get(d) is not None]
                    lline = _stddev.format_line(
                        "this query", [tier_df] + reps,
                        ordered=_stddev.is_ordered(query), sample_word="larger")
                    if lline:
                        print("\n" + lline, flush=True)
                except Exception:
                    pass
                next_prev_name = "the estimation on the larger sample"
            # the tier session is already at the budget it ran with
            P.conn, P.res, P.ts, P.df = T["conn"], None, tier_dur, tier_df
            P.sidecar, P.name = tier["sidecar"], next_prev_name
            return _speculate.NEXT

        return [s_estimate, s_run, s_print]

    steps = [s for tier in plan for s in _steps(tier)]
    steps.append(lambda ctl: _speculate.Done(_ExecResult(P.df)))
    try:
        return _speculate.run_chain(_ask_proceed, steps, logger=logger, label="exec")
    finally:
        for c in to_close:
            with contextlib.suppress(Exception):
                c.close()


def _tier_stage(tier, tier_conn, query, params, m, t, kind, logger):
    """The run of one escalation tier as a resumable speculation stage: the
    primary query on ``tier_conn`` plus, on the larger sample, the replicas
    (each at the tier's equal share). Returns the stage's state dict
    ``{"df", "dur", "reps"}``; a stop keeps the replicas that finished."""
    st = {"done": False, "df": None, "dur": None, "reps": {}}

    def stage(ctl):
        repl = None
        missing = [d for d in tier["replicas"] if d not in st["reps"]]
        if not tier["is_full"] and missing:
            repl = _stddev.ReplicaExecRunner(query, params, m, t, missing,
                                             share=tier["share"])
        try:
            with _speculate.interruptible(ctl, repl.close if repl else (lambda: None)):
                if not st["done"]:
                    if logger is not None:
                        logger.event("exec_start", kind=kind)
                    try:
                        with _speculate.interruptible(ctl, tier_conn.cancel_safe):
                            t1 = time.perf_counter()
                            cur = tier_conn.execute(query, params)
                            df = _conn.fetch_df(cur)
                            dur = time.perf_counter() - t1
                    except Exception:
                        _speculate.check(ctl)
                        raise
                    if logger is not None:
                        logger.event("exec_end", kind=kind)
                    st.update(done=True, df=df, dur=dur)
                if repl is not None:
                    st["reps"].update(repl.results_by_db())
        except BaseException:
            if repl is not None:
                repl.close()
                st["reps"].update(repl.results_by_db())   # keep the finished ones
            raise
        _speculate.check(ctl)
        return st

    return stage


def _print_cap():
    from ._ui import _ROW_DISPLAY_CAP
    return _ROW_DISPLAY_CAP
