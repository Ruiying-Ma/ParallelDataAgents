"""Worker-side: run ONE extracted snippet under a staged duckloop project and
record per-pass times. Runs IN the staged work dir (cwd), with duckloop/ on the
path and DUCKLOOP_SAMPLE_DB / DUCKLOOP_SAMPLE_DB_LARGE / DUCKLOOP_LOG set by the
caller.

- routes ``import duckdb`` to the duckloop wrapper (like sitecustomize),
- monkeypatches ``connect`` to FORCE memory_limit / threads (override the
  snippet's hardcoded values) — no snippet edit,
- feeds ``Y`` to every ``[Y/N]`` prompt (always proceed),
- execs the snippet (its stdout/stderr are inherited -> captured by the caller),
- parses the events log into per-pass durations and writes a JSON summary.

Usage:
    python _run_one.py --snippet S.py --events events.jsonl --summary out.json \
        [--yes 6] [--memory 24GB] [--threads 4]
"""
from __future__ import annotations

import argparse
import io
import json
import os
import runpy
import sys


def _route_duckdb():
    """Make ``import duckdb`` resolve to the duckloop wrapper (cwd's duckloop/)."""
    sys.path.insert(0, os.getcwd())
    import duckloop  # noqa: F401  (assembled package in the work dir)
    sys.modules["duckdb"] = duckloop
    return duckloop


def _force_connect(duckdb_mod, memory_limit, threads):
    orig = duckdb_mod.connect

    def patched(*a, **k):
        k = dict(k)
        k["memory_limit"] = memory_limit
        k["threads"] = threads
        return orig(*a, **k)

    duckdb_mod.connect = patched


def parse_events(path):
    """Group events by loop_id and compute per-pass durations.

    Returns {"calls": [...], "missing_full": bool}. Each call:
        {loop_id, type: 'loop'|'execute', passes: [{kind, dur_s, batch_index?}]}
    con.execute -> exec_start/exec_end per kind (sample/large/full).
    con.loop    -> batch_start/batch_end per kind (sample may repeat: the two
                   small passes; then large).
    """
    if not os.path.exists(path):
        return {"calls": [], "missing_full": None, "note": "no events file"}
    by_id = {}
    for line in open(path):
        line = line.strip()
        if not line:
            continue
        try:
            d = json.loads(line)
        except Exception:
            continue
        by_id.setdefault(d.get("loop_id"), []).append(d)

    calls = []
    any_execute = False
    any_missing_full = False
    for lid, evs in by_id.items():
        is_loop = any(e.get("event") == "loop_start" for e in evs)
        is_exec = any(e.get("event") in ("exec_start", "exec_end") for e in evs)
        if not (is_loop or is_exec):
            continue
        passes = []
        if is_exec:
            any_execute = True
            # pair exec_start/exec_end per kind (one pair per kind per call)
            starts = {}
            for e in evs:
                if e.get("event") == "exec_start":
                    starts[e.get("kind")] = e.get("mono")
                elif e.get("event") == "exec_end":
                    k = e.get("kind")
                    if k in starts:
                        passes.append({"kind": k, "dur_s": e["mono"] - starts.pop(k)})
            kinds = {p["kind"] for p in passes}
            if "full" not in kinds:
                any_missing_full = True
            calls.append({"loop_id": lid, "type": "execute", "passes": passes,
                          "missing_full": "full" not in kinds})
        else:  # loop: batch pairs, keyed by (kind, batch_index)
            starts = {}
            for e in evs:
                if e.get("event") == "batch_start":
                    starts[(e.get("kind"), e.get("batch_index"))] = e.get("mono")
                elif e.get("event") == "batch_end":
                    key = (e.get("kind"), e.get("batch_index"))
                    if key in starts:
                        passes.append({"kind": key[0], "batch_index": key[1],
                                       "dur_s": e["mono"] - starts.pop(key)})
            passes.sort(key=lambda p: (p["kind"] != "sample", p.get("batch_index") or 0))
            calls.append({"loop_id": lid, "type": "loop", "passes": passes})
    return {"calls": calls,
            "missing_full": (any_missing_full if any_execute else None)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--snippet", required=True)
    ap.add_argument("--events", required=True)
    ap.add_argument("--summary", required=True)
    ap.add_argument("--yes", type=int, default=6)
    ap.add_argument("--memory", default="24GB")
    ap.add_argument("--threads", type=int, default=4)
    args = ap.parse_args()

    # fresh events log for THIS run
    os.environ["DUCKLOOP_LOG"] = os.path.abspath(args.events)
    try:
        if os.path.exists(args.events):
            os.remove(args.events)
    except Exception:
        pass

    duckdb_mod = _route_duckdb()
    _force_connect(duckdb_mod, args.memory, args.threads)

    # always answer Y at every [Y/N] prompt
    sys.stdin = io.StringIO("Y\n" * args.yes)

    exc = None
    try:
        runpy.run_path(args.snippet, run_name="__main__")
    except SystemExit:
        pass
    except Exception as e:  # noqa: BLE001  record but still emit the summary
        import traceback
        traceback.print_exc()
        exc = repr(e)

    summary = parse_events(args.events)
    summary["error"] = exc
    with open(args.summary, "w") as f:
        json.dump(summary, f, indent=2)


if __name__ == "__main__":
    main()
