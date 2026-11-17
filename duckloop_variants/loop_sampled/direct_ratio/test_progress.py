"""Prove the direct_ratio sampling variant reports PROGRESS as it runs.

Three proofs:

PROOF A — estimator math (deterministic, no timing)
    Drive a ``ProgressReporter`` directly with fixed per-query
    durations and assert the structured ``progress`` events carry the
    exact contract:
        avg_s            = mean of recorded query durations
        est_next_interval= min(floor(interval / avg), remaining)
        eta_pass_s       = remaining * avg

PROOF B — background heartbeat fires mid-pass
    With a tiny interval and NO query ever completing, assert the timer
    thread still emits ``periodic`` ticks (the ">15s single query"
    scenario in miniature) and that they read as "measuring throughput".

PROOF C — end-to-end through con.loop
    Run a real sweep and confirm pass START / END prose reaches stdout
    and a per-query ``progress`` event (``trigger=query``) is logged for
    every query. direct_ratio runs exactly ONE pass, at the caller's
    ``sample_ratio``.

Run:
    python duckloop_variants/loop_sampled/direct_ratio/test_progress.py
"""
from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import time
from contextlib import ExitStack, redirect_stdout
from pathlib import Path

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
sys.path.insert(0, _REPO_ROOT)

import duckloop as dl
from duckloop_variants._overlay import apply_variant, install_module

# _progress.py is shared by the sampling variants and lives one level up.
# In a deployed agent project the runner copies it into ``duckloop/`` and
# ``_sample.py`` imports it as ``from . import _progress``; here we load it
# directly to drive the reporter in PROOF A/B, and install it as
# ``duckloop._progress`` in PROOF C so the overlaid ``_sample.py`` resolves.
import importlib.util as _ilu

HERE = Path(__file__).resolve().parent
SAMPLE_FILE = HERE / "_sample.py"
LOOP_FILE = HERE / "_loop.py"
PROGRESS_FILE = HERE.parent / "_progress.py"

_spec = _ilu.spec_from_file_location("_progress_under_test", PROGRESS_FILE)
_progress = _ilu.module_from_spec(_spec)
_spec.loader.exec_module(_progress)


class CaptureLogger:
    """Stand-in for duckloop._log.LoopLog that just collects events."""

    def __init__(self):
        self.events = []

    def event(self, event, **fields):
        rec = {"event": event}
        rec.update(fields)
        self.events.append(rec)


def proof_a_estimator_math():
    print("\n── PROOF A: estimator math ──")
    cap = CaptureLogger()
    # interval=2.0, avg will be 0.5 → floor(2.0/0.5)=4 queries/interval.
    r = _progress.ProgressReporter(total_passes=1, logger=cap, interval=2.0)
    r.start()
    try:
        r.begin_pass(1, 0.3, total_queries=10)
        r.record_query(0.5)
        r.record_query(0.5)
        r.end_pass()
    finally:
        r.close()

    q_events = [e for e in cap.events if e.get("trigger") == "query"]
    assert len(q_events) == 2, f"expected 2 query events, got {len(q_events)}"
    last = q_events[-1]
    print(f"  2nd query snapshot: {last}")
    assert last["processed"] == 2 and last["remaining"] == 8, last
    assert abs(last["avg_s"] - 0.5) < 1e-9, last
    assert last["est_next_interval"] == min(int(2.0 / 0.5), 8) == 4, last
    assert abs(last["eta_pass_s"] - 8 * 0.5) < 1e-9, last

    starts = [e for e in cap.events if e.get("trigger") == "pass_start"]
    ends = [e for e in cap.events if e.get("trigger") == "pass_end"]
    assert len(starts) == 1 and len(ends) == 1, (starts, ends)
    print("  ✓ avg_s, est_next_interval (capped at remaining), eta_pass_s all exact")
    print("  ✓ exactly one pass_start and one pass_end event")


def proof_b_heartbeat_fires_midpass():
    print("\n── PROOF B: background heartbeat fires mid-pass ──")
    cap = CaptureLogger()
    buf = io.StringIO()
    r = _progress.ProgressReporter(total_passes=1, logger=cap, interval=0.2)
    r.start()
    try:
        with redirect_stdout(buf):
            r.begin_pass(1, 0.3, total_queries=3)
            # Never record a query — emulates a single query running far
            # longer than the interval. The timer thread must still tick.
            time.sleep(0.75)
            r.end_pass()
    finally:
        r.close()

    periodic = [e for e in cap.events if e.get("trigger") == "periodic"]
    print(f"  periodic ticks while first query 'ran': {len(periodic)}")
    assert len(periodic) >= 2, f"heartbeat did not fire mid-pass: {len(periodic)} ticks"
    assert all(e["processed"] == 0 and e["avg_s"] is None for e in periodic), periodic
    out = buf.getvalue()
    assert "measuring throughput" in out, out
    print("  ✓ timer thread emitted periodic ticks with no completed query")
    print("  ✓ stdout shows 'measuring throughput' while the query is in-flight")


def proof_c_end_to_end():
    print("\n── PROOF C: end-to-end through con.loop ──")
    con = dl.connect()
    con.execute("CREATE TABLE big AS SELECT i AS v FROM range(1, 200001) t(i)")

    template = "SELECT {b} AS b, COUNT(*) AS c FROM big WHERE v % {b} = 0"
    b_values = [2, 3, 5]

    tmp = tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False)
    tmp.close()
    buf = io.StringIO()
    try:
        os.environ["DUCKLOOP_LOG"] = tmp.name
        with ExitStack() as stack:
            # Install duckloop._progress first so the overlaid _sample.py's
            # ``from . import _progress`` resolves (mirrors the runner shipping
            # _progress.py into the agent's duckloop/).
            stack.enter_context(install_module("duckloop._progress", str(PROGRESS_FILE)))
            stack.enter_context(apply_variant(
                variant_file=str(SAMPLE_FILE),
                target_module="duckloop._sample", attrs=["run_passes"]))
            stack.enter_context(apply_variant(
                variant_file=str(LOOP_FILE),
                target_module="duckloop._loop", attrs=["loop"]))
            with redirect_stdout(buf):
                # direct_ratio runs exactly ONE pass at sample_ratio.
                for _ in con.loop(template, b=b_values, sample_ratio=0.3):
                    pass
        out = buf.getvalue()
        events = [json.loads(l) for l in Path(tmp.name).read_text().splitlines() if l.strip()]
    finally:
        os.environ.pop("DUCKLOOP_LOG", None)
        os.unlink(tmp.name)
        con.close()

    prog = [e for e in events if e["event"] == "progress"]
    by_trigger = {}
    for e in prog:
        by_trigger.setdefault(e["trigger"], []).append(e)
    n_query_events = len(by_trigger.get("query", []))
    n_starts = len(by_trigger.get("pass_start", []))
    n_ends = len(by_trigger.get("pass_end", []))
    print(f"  triggers logged: { {k: len(v) for k, v in by_trigger.items()} }")

    # single pass at 0.3 → 1 pass × 3 queries = 3 query events.
    assert n_starts == 1 and n_ends == 1, (n_starts, n_ends)
    assert n_query_events == 3, n_query_events
    assert round(by_trigger["pass_start"][0]["ratio"], 6) == 0.3
    assert out.count("starting —") == 1, out
    assert out.count("finished —") == 1, out
    # per-query payloads still print (kept), one per query.
    assert out.count("b") >= 3  # payload tuples contain the df with column 'b'
    print("  ✓ 1 pass_start + 1 pass_end prose line on stdout (ratio 0.3)")
    print("  ✓ 3 per-query progress events logged to JSONL")
    print("  ✓ per-query (ratio, df) payloads still printed")


def main():
    print("=== test: direct_ratio reports progress ===")
    proof_a_estimator_math()
    proof_b_heartbeat_fires_midpass()
    proof_c_end_to_end()
    print("\nPASS — progress reporting: math, heartbeat, and end-to-end wiring")


if __name__ == "__main__":
    main()
