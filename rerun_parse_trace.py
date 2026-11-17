#!/usr/bin/env python3
"""Rerun parse_trace.py on every trial under tasks/<TASK>/trials and refresh the
latency/steps block of each trial's time.txt in place.

time.txt is written by run_claude.py / run_codex.py as:
    $ python <parse_trace> <raw_trace>     (header line)
    <latency block: 3 separator lines + LLM/Tool steps + E2E/LLM/Tool times>
    <blank line>
    <final answer>

We re-run parse_trace.py on the trial's raw_trace.jsonl and splice the fresh
latency block back in, keeping the original header line and the final answer
verbatim. Trials with no raw_trace.jsonl (failed runs) are skipped.

Usage: python rerun_parse_trace.py [TASK]   (default: gender_spending_pattern)
"""
import os
import sys
import glob
import subprocess

REPO = os.path.dirname(os.path.abspath(__file__))
PARSE_TRACE = os.path.join(REPO, "parse_trace.py")
SEP = "─" * 40

TASK = sys.argv[1] if len(sys.argv) > 1 else "gender_spending_pattern"
TRIALS = os.path.join(REPO, "tasks", TASK, "trials")


def fresh_latency(raw_trace, html_out):
    proc = subprocess.run(
        [sys.executable, PARSE_TRACE, raw_trace, "-o", html_out],
        capture_output=True, text=True,
    )
    lines = [l for l in proc.stdout.splitlines() if not l.startswith("Written → ")]
    return lines, proc.stderr


def update_time_txt(folder):
    raw = os.path.join(folder, "raw_trace.jsonl")
    tt = os.path.join(folder, "time.txt")
    if not os.path.isfile(raw):
        return "skip (no raw_trace.jsonl)"

    new_block, stderr = fresh_latency(raw, os.path.join(folder, "raw_trace.html"))
    if stderr.strip():
        print(f"  parse_trace stderr:\n{stderr}", file=sys.stderr)

    if os.path.isfile(tt):
        old = open(tt).read().splitlines()
        header = old[0] if old else f"$ python {PARSE_TRACE} {raw}"
        sep_idxs = [i for i, l in enumerate(old) if l.strip() == SEP]
        tail = old[sep_idxs[2] + 1:] if len(sep_idxs) >= 3 else []
    else:
        header = f"$ python {PARSE_TRACE} {raw}"
        tail = []

    content = "\n".join([header] + new_block + tail).rstrip("\n") + "\n"
    with open(tt, "w") as f:
        f.write(content)
    # pull the headline numbers for the console summary
    e2e = next((l.split(":", 1)[1].strip() for l in new_block if "End-to-End" in l), "?")
    return f"updated (E2E {e2e})"


def main():
    folders = sorted(glob.glob(os.path.join(TRIALS, "*")))
    folders = [f for f in folders if os.path.isdir(f)]
    if not folders:
        print(f"No trials under {TRIALS}")
        return
    for f in folders:
        status = update_time_txt(f)
        print(f"[{os.path.basename(f)}] {status}")


if __name__ == "__main__":
    main()
