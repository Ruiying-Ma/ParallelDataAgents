"""Live progress reporter for a multi-pass, query-by-query workload.

This module is fully self-contained: it knows nothing about what the
queries are or who runs them. A caller drives a ``ProgressReporter``
through the lifecycle described below; in return it emits human-readable
progress and structured progress events as the work proceeds.

Model. The work is organised as one or more *passes*; each pass runs a
fixed number of *queries*, one after another, and the caller brackets a
pass with a begin/end call and reports each query's measured duration.
Because queries run synchronously, the caller only hands control back to
this reporter *between* queries. So that progress still appears on a
steady wall-clock cadence — even while a single slow query is still
running — the reporter runs its own background daemon thread that prints
a snapshot every ``interval`` seconds, timed from the start of the
current pass.

Reported per pass (CURRENT-PASS-ONLY — no attempt to predict later
passes):

  * processed / remaining query counts;
  * the average per-query time since this pass started — the mean of the
    measured query durations the caller reported, so any one-time setup
    done before the queries is not folded into the per-query figure;
  * the estimated number of queries that will complete in the next
    ``interval`` seconds (``floor(interval / avg)``, capped at the number
    remaining);
  * the estimated time from now to finish this pass (``remaining * avg``).

Two output channels:

  * stdout — a human-readable prose line on pass START, pass END, and
    every ``interval`` seconds in between;
  * a structured event sink — an optional ``logger`` object (anything
    with an ``event(name, **fields)`` method) is sent a ``progress``
    event on EVERY query plus each start / periodic / end tick. The
    ``trigger`` field (``pass_start`` | ``query`` | ``periodic`` |
    ``pass_end``) tells the four apart.

Thread-safety. All shared mutable state is guarded by a single
``Condition``, and that same lock serializes every stdout write — so the
background thread's prose never interleaves with the per-query payloads
the caller prints through :meth:`ProgressReporter.print_payload`.
"""
from __future__ import annotations

import time


# Wall-clock cadence (seconds) for the periodic heartbeat, measured from
# the start of each pass.
DEFAULT_INTERVAL = 15.0


class ProgressReporter:
    """Background-threaded progress reporter for one multi-pass workload.

    Lifecycle the caller must follow:

      1. construct one reporter for the whole workload and :meth:`start`
         it (this launches the background heartbeat thread);
      2. call :meth:`begin_pass` at the start of each pass and
         :meth:`end_pass` at its end;
      3. call :meth:`record_query` once after each query completes,
         passing that query's measured duration;
      4. route the per-query payload print through :meth:`print_payload`
         so it stays ordered with the heartbeat prose;
      5. :meth:`close` the reporter when the workload finishes — also on
         early break-out or abandonment — to stop the thread.
    """

    def __init__(self, total_passes, logger=None, interval=DEFAULT_INTERVAL):
        import threading

        self._total_passes = total_passes
        self._logger = logger
        self._interval = interval

        self._cv = threading.Condition()
        self._stop = False

        # ---- per-pass state (guarded by self._cv) ----
        self._active = False
        self._gen = 0          # bumped on every begin_pass / end_pass
        self._pass_index = 0   # 1-based
        self._ratio = None
        self._total_q = 0
        self._processed = 0
        self._sum_exec = 0.0   # sum of measured per-query execution times
        self._pass_start = None

        self._thread = threading.Thread(
            target=self._run, name="duckloop-progress", daemon=True
        )

    # ---- lifecycle ----------------------------------------------------
    def start(self):
        self._thread.start()

    def close(self):
        with self._cv:
            self._stop = True
            self._cv.notify_all()
        self._thread.join(timeout=2.0)

    # ---- pass / query transitions (called by the caller as work runs) -
    def begin_pass(self, pass_index, ratio, total_queries):
        with self._cv:
            self._gen += 1
            self._active = True
            self._pass_index = pass_index
            self._ratio = ratio
            self._total_q = total_queries
            self._processed = 0
            self._sum_exec = 0.0
            self._pass_start = time.perf_counter()
            self._emit_locked("pass_start", self._snapshot_locked())
            # Wake the timer so it resets its cadence to this pass start.
            self._cv.notify_all()

    def record_query(self, exec_seconds):
        with self._cv:
            self._processed += 1
            self._sum_exec += exec_seconds
            # Sent to the structured sink only; the per-query payload
            # itself is printed separately via print_payload(), so there
            # is no per-query prose line.
            self._log_locked("query", self._snapshot_locked())

    def end_pass(self):
        with self._cv:
            self._active = False
            self._emit_locked("pass_end", self._snapshot_locked())
            self._cv.notify_all()

    def print_payload(self, obj):
        """Print the caller's per-query payload object under the shared
        lock, so it never interleaves with the background thread's
        progress prose."""
        with self._cv:
            print(obj, flush=True)

    # ---- background heartbeat ----------------------------------------
    def _run(self):
        with self._cv:
            while True:
                if self._stop:
                    return
                if not self._active:
                    self._cv.wait()
                    continue
                gen = self._gen
                now = time.perf_counter()
                elapsed = now - self._pass_start
                # Next tick aligned to pass start: pass_start + k*interval.
                k = int(elapsed // self._interval) + 1
                deadline = self._pass_start + k * self._interval
                self._cv.wait(timeout=max(deadline - now, 0.0))
                if self._stop:
                    return
                if self._gen != gen or not self._active:
                    # Pass boundary moved while we waited — recompute.
                    continue
                self._emit_locked("periodic", self._snapshot_locked())

    # ---- snapshot + emit (all assume self._cv is held) ----------------
    def _snapshot_locked(self):
        now = time.perf_counter()
        processed = self._processed
        remaining = max(self._total_q - processed, 0)
        avg = (self._sum_exec / processed) if processed else None
        if avg and avg > 0:
            est_next = min(int(self._interval / avg), remaining)
            eta_pass = remaining * avg
        else:
            est_next = None
            eta_pass = None
        return {
            "pass_index": self._pass_index,
            "total_passes": self._total_passes,
            "ratio": self._ratio,
            "processed": processed,
            "remaining": remaining,
            "total_queries": self._total_q,
            "avg_s": (round(avg, 4) if avg is not None else None),
            "est_next_interval": est_next,
            "eta_pass_s": (round(eta_pass, 4) if eta_pass is not None else None),
            "interval_s": self._interval,
            "elapsed_pass_s": (
                round(now - self._pass_start, 4) if self._pass_start is not None else 0.0
            ),
        }

    def _emit_locked(self, trigger, snap):
        line = _format_line(trigger, snap)
        if line:
            print(line, flush=True)
        self._log_locked(trigger, snap)

    def _log_locked(self, trigger, snap):
        if self._logger is not None:
            self._logger.event("progress", trigger=trigger, **snap)


def _format_line(trigger, s):
    """Render a human-prose stdout line for a snapshot, or ``None`` for
    triggers that have no stdout line (the per-query ``query`` tick, which
    goes only to the structured sink)."""
    pi, tp, r = s["pass_index"], s["total_passes"], s["ratio"]
    interval = int(s["interval_s"])

    if trigger == "pass_start":
        return (
            f"Progress: sampling pass {pi}/{tp} at ratio {r:.2f} starting "
            f"— {s['total_queries']} queries to process."
        )

    if trigger == "pass_end":
        avg = s["avg_s"]
        avg_txt = f"avg {avg:.2f}s/query" if avg else "no queries timed"
        return (
            f"Progress: sampling pass {pi}/{tp} at ratio {r:.2f} finished "
            f"— {s['processed']} queries in {s['elapsed_pass_s']:.1f}s ({avg_txt})."
        )

    if trigger == "periodic":
        avg = s["avg_s"]
        if not avg:
            return (
                f"Progress: pass {pi}/{tp} ratio {r:.2f} — measuring throughput "
                f"(first query still running, {s['elapsed_pass_s']:.0f}s elapsed)."
            )
        return (
            f"Progress: pass {pi}/{tp} ratio {r:.2f} — "
            f"{s['processed']} processed, {s['remaining']} remaining; "
            f"avg {avg:.2f}s/query; ~{s['est_next_interval']} queries in next "
            f"{interval}s; ~{s['eta_pass_s']:.1f}s to finish this pass."
        )

    # trigger == "query": goes to the structured sink only (the caller
    # prints the payload itself), so there is no stdout prose line.
    return None
