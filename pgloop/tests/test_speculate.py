#!/usr/bin/env python3
"""Speculation at the [Y/N] checkpoints (``_speculate``), end to end.

Same setup as ``test_e2e.py`` (test PostgreSQL + tiers + env). Each prompt is
answered by a script: ``(delay_s, answer)`` -- the answer arrives ``delay_s``
after the prompt, as an agent's would. Queries sleep (``pg_sleep``) so a stage
is still running, or already done, when the answer arrives. Checks per case:
result, output order, what was re-run after a stop, the stop delay after an N,
and that no query / scratch schema is left behind. Exits non-zero on failure.
"""
from __future__ import annotations

import io
import re
import sys
import time
from contextlib import redirect_stdout

import psycopg          # -> pgloop, via sitecustomize

assert getattr(psycopg, "_IS_PGLOOP_WRAPPER", False), "shim not active"
import pgloop._exec as _exec          # noqa: E402
import pgloop._passes as _passes      # noqa: E402
import pgloop._pool as _pool          # noqa: E402
import pgloop._speculate as _spec     # noqa: E402
import pgloop._sql as _sql            # noqa: E402
import pgloop._stddev as _stddev      # noqa: E402

SCRIPT = []        # pending (delay_s, answer) per prompt
ANSWERED = []      # (question, answer, perf_counter at answer)
ASKED = []         # perf_counter when each prompt was shown


def _scripted(q):
    ASKED.append(time.perf_counter())
    delay, ans = SCRIPT.pop(0)
    print(q, flush=True)
    time.sleep(delay)
    ANSWERED.append((q, ans, time.perf_counter()))
    print(f"<answer {ans}>", flush=True)
    return ans == "Y"


_exec._ask_proceed = _scripted
_passes._ask_proceed = _scripted

# spies: which replica databases each runner started; how often each loop
# query was executed
REPLICA_RUNS = []
_orig_rer = _stddev.ReplicaExecRunner.__init__


def _spy_rer(self, query, parameters, mem_bytes, threads, dbnames, share=None):
    REPLICA_RUNS.append(list(dbnames or []))
    _orig_rer(self, query, parameters, mem_bytes, threads, dbnames, share=share)


_stddev.ReplicaExecRunner.__init__ = _spy_rer
WRAPS = {}             # (pass kind, query index) -> executions in the pool
_PASS = [None]
_orig_wrap = _sql.wrap
_orig_run_pool = _pool.run_pool


def _spy_wrap(idx, part):
    if _PASS[0] is not None:
        key = (_PASS[0], idx)
        WRAPS[key] = WRAPS.get(key, 0) + 1
    return _orig_wrap(idx, part)


def _spy_run_pool(*a, **k):
    _PASS[0] = k.get("kind")
    try:
        return _orig_run_pool(*a, **k)
    finally:
        _PASS[0] = None


_sql.wrap = _spy_wrap
_pool.run_pool = _spy_run_pool


def run(label, fn, script, budget):
    SCRIPT[:] = list(script)
    ANSWERED.clear()
    ASKED.clear()
    REPLICA_RUNS.clear()
    WRAPS.clear()
    _spec.SPECULATION_BUDGET_S = budget
    buf = io.StringIO()
    t0 = time.perf_counter()
    with redirect_stdout(buf):
        out = fn()
    t_end = time.perf_counter()
    assert not SCRIPT, f"{label}: unanswered script {SCRIPT}"
    text = buf.getvalue()
    print(f"\n######## {label} ({t_end - t0:.1f}s)\n{text[-3000:]}")
    return out, text, t0, t_end


def active(raw):
    return raw.execute(
        "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' "
        "AND backend_type = 'client backend' AND pid <> pg_backend_pid()").fetchone()[0]


def scratch_schemas(conn):
    return [r[0] for r in conn.execute(
        "SELECT nspname FROM pg_namespace WHERE nspname LIKE 'duckloop\\_scratch\\_%'"
    ).fetchall()]


def main():
    conn = psycopg.connect("dbname=warehouse",
                           options="-c work_mem=256MB -c max_parallel_workers_per_gather=1")
    raw = psycopg.Connection.connect(dbname="tpcds1", autocommit=True)
    l1 = psycopg.Connection.connect(dbname="t1_l1", autocommit=True)
    s1 = psycopg.Connection.connect(dbname="t1_s1", autocommit=True)
    truth = raw.execute("SELECT count(*) FROM item").fetchone()[0]

    # the primary larger sample (t1_l1) and the full data sleep 4 s; the larger
    # replica (t1_l2) and the small samples do not
    q = ("SELECT a.n FROM (SELECT count(*) AS n FROM item) a, (SELECT pg_sleep("
         "CASE current_database() WHEN 't1_l1' THEN 4 WHEN 'tpcds1' THEN 4 ELSE 0 END)) s")

    # A. execute: Y while each stage is still running -> no rerun, no idle time
    res, text, t0, t1 = run("A execute: Y while running",
                            lambda: conn.execute(q), [(1, "Y"), (1, "Y")], budget=60)
    assert res.fetchone()[0] == truth
    assert [r for r in REPLICA_RUNS if "t1_l2" in r] == [["t1_l2"]], REPLICA_RUNS
    assert "standard deviation across 2 larger samples" in text, text
    assert t1 - t0 < 4 + 4 + 4, f"stages did not overlap the answers ({t1 - t0:.1f}s)"
    assert active(raw) == 0

    # B. execute: Y after the larger stage is done (answer at 6 s, stage 4 s);
    #    then N on the full data mid-run -> measure the stop delay
    res, text, t0, t1 = run("B execute: Y after done, then N mid-run",
                            lambda: conn.execute(q), [(6, "Y"), (1, "N")], budget=60)
    assert res.fetchone()[0] == truth
    stop_delay = t1 - ANSWERED[-1][2]
    print(f"[B] stop delay after N: {stop_delay * 1000:.0f} ms")
    assert stop_delay < 2.0, stop_delay
    i_shown = text.index("Estimated query results (estimated on a larger sample)")
    assert text.index("<answer Y>") < i_shown, "larger-sample result shown before the answer"
    assert active(raw) == 0 and active(l1) == 0

    # C. execute: budget expires (1.5 s) while the primary sleeps; the replica
    #    t1_l2 finished -> kept; a late Y (3 s) re-runs ONLY the primary
    res, text, t0, t1 = run("C execute: budget stop, late Y",
                            lambda: conn.execute(q), [(3, "Y"), (0.3, "N")], budget=1.5)
    assert res.fetchone()[0] == truth
    larger_runs = [r for r in REPLICA_RUNS if "t1_l2" in r]
    assert larger_runs == [["t1_l2"]], f"replica re-run after the stop: {REPLICA_RUNS}"
    assert "standard deviation across 2 larger samples" in text, text
    assert active(raw) == 0 and active(l1) == 0

    # loops: 40 queries x pg_sleep(1) (8 workers -> ~5 s per pass)
    prefix = ("WITH base AS (SELECT ss_net_paid, i_category FROM store_sales "
              "JOIN item ON ss_item_sk = i_item_sk)")
    cats = [r[0] for r in raw.execute(
        "SELECT DISTINCT rtrim(i_category) FROM item WHERE i_category IS NOT NULL "
        "ORDER BY 1").fetchall()][:10]
    tmpl = ("SELECT '{cat}' AS cat, {lo} AS lo, count(*) AS n, avg(ss_net_paid) AS spend "
            "FROM base, (SELECT pg_sleep(1)) s WHERE i_category = '{cat}' "
            "AND ss_net_paid > {lo}")
    los = [0, 1, 2, 3]
    n_q = len(cats) * len(los)

    def _loop():
        return conn.loop(tmpl, prefix=prefix, cat=cats, lo=los,
                         order_by=[("spend", "desc")], top_k=0.5)

    # D. loop: both stages stopped by the budget (1.5 s), late Y (3.5 s) resumes
    out, text, t0, t1 = run("D loop: budget stop + resume at both checkpoints",
                            _loop, [(3.5, "Y"), (3.5, "Y")], budget=1.5)
    n_surv = int(re.search(r"top_k=0.5 \((\d+)\) queries", text).group(1))
    assert len(out) == n_surv, (len(out), n_surv)
    for kind in ("sample", "large"):
        runs = {i: c for (k, i), c in WRAPS.items() if k == kind}
        reruns = {i: c for i, c in runs.items() if c > 1}
        print(f"[D] {kind} pass: {len(runs)} queries run, {len(reruns)} of them twice "
              f"(running when the budget stopped the stage)")
        assert all(c == 2 for c in reruns.values()), reruns
        assert 0 < len(reruns) <= 8, reruns          # at most the 8 running at the stop
    assert text.count("Materializing prefix as table(s) base for the larger sample run") == 1, text
    rows = [ln for ln in text.splitlines() if ln.startswith("\t") and "/" in ln.split()[0]]
    done = [int(ln.split()[0].split("/")[0]) for ln in rows]
    print(f"[D] progress rows 'done': {done}")
    assert f"{n_q}/{n_q}" in text and f"{n_surv}/{n_surv}" in text, text
    assert "the standard deviation across 2 larger samples" in text, text
    assert scratch_schemas(s1) == [] and scratch_schemas(l1) == []
    assert active(raw) == 0 and active(l1) == 0 and active(s1) == 0

    # E. loop: Y while running (no budget stop) at the first checkpoint, N mid-run
    #    at the tier -> nothing left running, scratch dropped
    out, text, t0, t1 = run("E loop: Y while running, then N mid tier pass",
                            _loop, [(1, "Y"), (2.5, "N")], budget=60)
    assert len(out) == n_q, len(out)                   # the small-sample results
    assert all(c == 1 for c in WRAPS.values()), WRAPS
    stop_delay = t1 - ANSWERED[-1][2]
    print(f"[E] stop delay after N: {stop_delay * 1000:.0f} ms")
    assert stop_delay < 2.5, stop_delay
    assert scratch_schemas(s1) == [] and scratch_schemas(l1) == []
    assert active(raw) == 0 and active(l1) == 0 and active(s1) == 0

    # ---- chaining through every remaining stage ----
    # F. execute: a long wait at prompt 1 (12 s) -> the chain runs the larger
    #    sample AND the full data meanwhile; both later answers are instant
    res, text, t0, t1 = run("F execute: long wait at P1, chain finishes the call",
                            lambda: conn.execute(q), [(12, "Y"), (0.2, "Y")], budget=60)
    assert res.fetchone()[0] == truth
    p2_after_y1 = ASKED[1] - ANSWERED[0][2]
    end_after_y2 = t1 - ANSWERED[1][2]
    print(f"[F] prompt 2 shown {p2_after_y1 * 1000:.0f} ms after Y1; "
          f"call returned {end_after_y2 * 1000:.0f} ms after Y2")
    assert p2_after_y1 < 0.5 and end_after_y2 < 0.5, (p2_after_y1, end_after_y2)
    assert "Query results on the full data" in text

    # G. loop: the chain ran the tier pass during a long wait; N at prompt 2 ->
    #    the small-sample results, nothing of the tier pass shown or left behind
    out, text, t0, t1 = run("G loop: chain ran ahead, then N at P2", _loop,
                            [(12, "Y"), (0.5, "N")], budget=60)
    assert len(out) == n_q, len(out)
    assert any(k == "large" for k, _ in WRAPS), "the chain did not run the tier pass"
    assert "Running the top_k" not in text.split("Proceed to a larger sample?")[-1], text
    assert "Results over a larger sample" not in text
    assert scratch_schemas(s1) == [] and scratch_schemas(l1) == []
    assert active(raw) == 0 and active(l1) == 0 and active(s1) == 0

    # H. execute: the budget (6 s) fires while the chain is already in the
    #    full-data run (larger sample done at ~4 s) -> segment 1 kept; a late Y
    #    shows it at once and the chain resumes the full-data run
    res, text, t0, t1 = run("H execute: budget fires in a later stage",
                            lambda: conn.execute(q), [(8, "Y"), (0.5, "Y")], budget=6)
    assert res.fetchone()[0] == truth
    assert text.count("Estimated query results (estimated on a larger sample)") == 1, text
    p2_after_y1 = ASKED[1] - ANSWERED[0][2]
    print(f"[H] prompt 2 shown {p2_after_y1 * 1000:.0f} ms after Y1 "
          f"(segment 1 finished before the budget)")
    assert p2_after_y1 < 0.5, p2_after_y1
    assert active(raw) == 0

    # I. an error in a later stage is shown only after the yes that reaches it:
    #    the full data divides by zero
    qe = ("SELECT 1 / (CASE current_database() WHEN 'tpcds1' THEN 0 ELSE 1 END) AS x")
    res, text, *_ = run("I1 execute: error in the full-data stage, N at P2",
                        lambda: conn.execute(qe), [(5, "Y"), (0.5, "N")], budget=60)
    assert res.fetchone()[0] == 1 and "division" not in text.lower()
    try:
        run("I2 execute: error in the full-data stage, Y at P2",
            lambda: conn.execute(qe), [(5, "Y"), (0.5, "Y")], budget=60)
        raise AssertionError("the full-data error was not raised")
    except AssertionError:
        raise
    except Exception as e:
        assert type(e).__name__ == "DivisionByZero", repr(e)
        print("[I2] division by zero raised after Y at P2, as without speculation")
    assert active(raw) == 0

    conn.close()
    print("\nALL SPECULATION CHECKS PASSED")


if __name__ == "__main__":
    sys.exit(main())
