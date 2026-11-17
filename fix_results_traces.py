#!/usr/bin/env python3
"""Reorganize claude run trace files under results/.

For each completed claude run dir (results/<task>/<mode_seg>_sf<sf>/<model>/run_*/)
whose raw_trace.jsonl is the OpenTelemetry trace (recordType metadata/span/log):
  1. rename  raw_trace.jsonl  ->  otlp_trace.jsonl
  2. copy the CC-native conversation trace (type user/assistant) from the run's
     archived project dir  ->  raw_trace.jsonl  (so parse_trace.py can read it)

The archived project dir is found from the OTLP metadata line's "folder" field
(authoritative), looked up under ~/paragent_projects/archive/<basename>.

Idempotent: a dir already holding otlp_trace.jsonl, or whose raw_trace.jsonl is
already CC-native, is skipped. Runs that have no findable CC trace are left
untouched (warned), so a dir is never left without a raw_trace.jsonl.

Safe to run while the sweep is going: results/<...>/raw_trace.jsonl only appears
after a run fully completes its save, so in-progress runs aren't touched.
"""
import json
import shutil
from pathlib import Path

REPO_ROOT = Path(__file__).parent
RESULTS = REPO_ROOT / "results"
ARCHIVE = Path.home() / "paragent_projects" / "archive"


def first_record(path: Path) -> dict:
    with open(path) as f:
        for line in f:
            line = line.strip()
            if line:
                return json.loads(line)
    return {}


def is_cc_native(path: Path) -> bool:
    # CC transcript records have a top-level "type" and no "recordType". The
    # first record may be any CC type (queue-operation, ai-title, user, ...),
    # so don't restrict to a fixed set; just exclude OTLP and codex-rollout.
    r = first_record(path)
    if "recordType" in r:
        return False  # OTLP
    if r.get("type") in ("session_meta", "turn_context", "event_msg", "response_item"):
        return False  # codex native rollout
    return r.get("type") is not None


def is_otlp(path: Path) -> bool:
    r = first_record(path)
    return r.get("recordType") in ("metadata", "span", "log")


def main():
    if not RESULTS.is_dir():
        print(f"[fix] no results dir at {RESULTS}")
        return
    run_dirs = sorted({p.parent for p in RESULTS.glob("*/*/*/run_*/raw_trace.jsonl")})
    if not run_dirs:
        print("[fix] no run dirs with raw_trace.jsonl found")
        return

    for d in run_dirs:
        raw = d / "raw_trace.jsonl"
        otlp = d / "otlp_trace.jsonl"
        rel = d.relative_to(RESULTS)

        if otlp.exists():
            print(f"[skip] {rel}: already has otlp_trace.jsonl")
            continue
        if is_cc_native(raw):
            print(f"[skip] {rel}: raw_trace.jsonl already CC-native")
            continue
        if not is_otlp(raw):
            print(f"[warn] {rel}: raw_trace.jsonl is neither OTLP nor CC-native; leaving as-is")
            continue

        folder = first_record(raw).get("folder", "")
        if not folder:
            print(f"[warn] {rel}: OTLP metadata has no 'folder'; cannot locate CC trace")
            continue
        cc = ARCHIVE / Path(folder).name / "raw_trace.jsonl"
        if not cc.is_file():
            print(f"[warn] {rel}: CC trace not found at {cc}; leaving as-is")
            continue
        if not is_cc_native(cc):
            print(f"[warn] {rel}: {cc} is not CC-native; leaving as-is")
            continue

        raw.rename(otlp)                 # OTLP -> otlp_trace.jsonl
        shutil.copy2(cc, raw)            # CC-native -> raw_trace.jsonl
        print(f"[ok]   {rel}: OTLP -> otlp_trace.jsonl, CC-native raw_trace.jsonl <- {cc}")


if __name__ == "__main__":
    main()
