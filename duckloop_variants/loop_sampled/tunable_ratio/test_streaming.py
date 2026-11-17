"""Prove: the tunable_ratio sampling variant STREAMS results — each
``(ratio, df)`` is yielded as soon as its query finishes, not buffered
until the whole loop is done.

Two independent proofs:

PROOF A — temporal spacing
    Force each per-part query to take a measurable amount of work.
    Time when each ``(ratio, df)`` arrives at the caller. Streaming
    means yields arrive at roughly per-query intervals; buffering
    means they all bunch at the end.

PROOF B — interleaved execute/yield events
    Wrap ``con._conn.execute`` with a timestamping proxy. Confirm
    that each batch's execute precedes its own yield AND the next
    execute starts only AFTER the previous yield is consumed — i.e.
    the generator suspends between batches.

Uses the sampling variant with the dumb default no-op materializer,
so ``ratio`` has no statistical effect — but the multi-pass control
flow and streaming shape are independent of materialization. Both the
``_loop`` and ``_sample`` axis files are overlaid so the ``sample_ratio``
kwarg is exposed on ``con.loop(...)``; here it defaults to 1.0, giving
ratios ``[0.1, 1.0]``.

Run:
    python duckloop_variants/loop_sampled/tunable_ratio/test_streaming.py
"""
from __future__ import annotations

import os
import sys
import time
import types
from contextlib import ExitStack
from pathlib import Path

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
sys.path.insert(0, _REPO_ROOT)

import duckloop as dl
from duckloop_variants._overlay import apply_variant, install_module


HERE = Path(__file__).resolve().parent
SAMPLE_FILE = HERE / "_sample.py"
LOOP_FILE = HERE / "_loop.py"
PROGRESS_FILE = HERE.parent / "_progress.py"


class ProxyConn:
    def __init__(self, real, log):
        object.__setattr__(self, "_real", real)
        object.__setattr__(self, "_log", log)

    def execute(self, sql, *args, **kwargs):
        snippet = sql.strip().splitlines()[0][:60]
        self._log.append(("execute", time.perf_counter(), snippet))
        return self._real.execute(sql, *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._real, name)


# No CTE prefix → sampling variant's `materialize_prefix` is the
# default no-op, so each ratio still runs the full data (same SQL),
# but the multi-pass and per-chunk streaming still applies.
TEMPLATE = (
    "SELECT {b} AS b, COUNT(*) AS c, SUM(v) AS s "
    "FROM big WHERE v % {b} = 0"
)
B_VALUES = [2, 3, 5, 7, 11]


def main():
    print("=== test: tunable_ratio streams (ratio, df) per chunk ===\n")

    con = dl.connect()
    con.execute("CREATE TABLE big AS SELECT i AS v FROM range(1, 5000001) t(i)")

    log = []
    real_conn = con._conn
    object.__setattr__(con, "_conn", ProxyConn(real_conn, log))

    try:
        with ExitStack() as stack:
            stack.enter_context(install_module("duckloop._progress", str(PROGRESS_FILE)))
            stack.enter_context(apply_variant(
                variant_file=SAMPLE_FILE,
                target_module="duckloop._sample",
                attrs=["run_passes"],
            ))
            stack.enter_context(apply_variant(
                variant_file=LOOP_FILE,
                target_module="duckloop._loop",
                attrs=["loop"],
            ))
            t0 = time.perf_counter()
            # sample_ratio defaults to 1.0 → ratios [0.1, 1.0].
            gen = con.loop(TEMPLATE, b=B_VALUES)
            assert isinstance(gen, types.GeneratorType), (
                f"loop() must be a generator under sampling variant; got {type(gen).__name__}"
            )

            yield_times = []
            ratios = []
            for ratio, df in gen:
                t = time.perf_counter()
                log.append(("yield", t, f"ratio={ratio} rows={len(df)}"))
                yield_times.append(t - t0)
                ratios.append(ratio)
                # Stop after the first ratio (0.1) to keep test runtime small
                # while still proving multi-batch streaming.
                if len(yield_times) == 5:
                    break
    finally:
        object.__setattr__(con, "_conn", real_conn)
        con.close()

    print(f"got {len(yield_times)} yields at ratios {ratios}")
    print(f"per-yield arrival times: {[f'{t:.3f}s' for t in yield_times]}")

    # ── PROOF A: temporal spacing ──
    print("\n── PROOF A: temporal spacing ──")
    t_first, t_last = yield_times[0], yield_times[-1]
    print(f"  first yield: {t_first:.3f}s")
    print(f"  last  yield: {t_last:.3f}s")
    assert t_first < 0.6 * t_last, (
        f"PROOF A FAIL: first yield at {t_first:.3f}s too close to last at {t_last:.3f}s"
    )
    gaps = [yield_times[i] - yield_times[i - 1] for i in range(1, len(yield_times))]
    print(f"  inter-yield gaps: {[f'{g:.3f}s' for g in gaps]}")
    assert min(gaps) > 0.001, f"PROOF A FAIL: gaps too small {gaps}"
    print("  ✓ first yield arrives well before last")
    print("  ✓ inter-yield gaps are non-trivial")

    # ── PROOF B: interleaved execute/yield events ──
    print("\n── PROOF B: interleaved execute/yield events ──")
    t_log0 = log[0][1]
    print("  event timeline (relative to first event):")
    for kind, t, snip in log:
        print(f"    {kind:>7s} @ +{t - t_log0:.3f}s   {snip}")

    exec_events = [(t, snip) for kind, t, snip in log if kind == "execute"]
    yield_events = [(t, snip) for kind, t, snip in log if kind == "yield"]

    # We may have one more execute than yield because we broke early.
    n = min(len(exec_events), len(yield_events))
    assert n >= 3, f"need at least 3 paired events for the proof, got {n}"

    for i in range(n):
        assert exec_events[i][0] < yield_events[i][0], (
            f"PROOF B FAIL: execute[{i}] did not precede yield[{i}]"
        )
    for i in range(n - 1):
        assert yield_events[i][0] < exec_events[i + 1][0], (
            f"PROOF B FAIL: execute[{i+1}] ran before yield[{i}] — generator did NOT suspend"
        )

    print("  ✓ each batch executes BEFORE its corresponding yield")
    print("  ✓ next batch executes AFTER the previous yield is consumed")
    print("  ✓ generator suspends between batches (true streaming)")

    print("\nPASS — variant streams (ratio, df) tuples per chunk")


if __name__ == "__main__":
    main()
