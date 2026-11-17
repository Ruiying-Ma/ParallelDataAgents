#!/usr/bin/env python3
"""Prove each claude trial's raw_trace.jsonl is the real Claude Code transcript.

For every claude folder under tasks/correlated_pairs/trials/, this:
  1. reconstructs where Claude Code wrote the native transcript:
       ~/.claude/projects/<encoded>/   where <encoded> is the project's original
       cwd (~/paragent_projects/<trial-name>) with '/' and '_' replaced by '-'.
  2. prints the source .jsonl path(s) found there.
  3. verifies the trial's raw_trace.jsonl is BYTE-IDENTICAL (md5) to that source.
  4. if the reconstructed dir is missing, falls back to scanning all of
     ~/.claude/projects/*/*.jsonl for a file with the same md5 (so provenance is
     found even if the encoding guess is off).
"""
import hashlib
import glob
import os
from pathlib import Path

TRIALS = Path("tasks/correlated_pairs/trials")
CC_ROOT = Path.home() / ".claude" / "projects"
PARAGENT = Path.home() / "paragent_projects"


def md5(path):
    h = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    claude_trials = sorted(d for d in TRIALS.glob("*claude-opus-4-7*") if d.is_dir())
    if not claude_trials:
        print("no claude trials found")
        return

    # cache md5 of every ~/.claude transcript once, for the fallback search
    cc_md5 = None

    for d in claude_trials:
        raw = d / "raw_trace.jsonl"
        print("=" * 90)
        print(f"trial         : {d}")
        if not raw.is_file():
            print("  raw_trace.jsonl: MISSING\n")
            continue
        raw_md5 = md5(raw)
        raw_lines = sum(1 for _ in open(raw, "rb"))
        print(f"  raw_trace.jsonl : {raw}")
        print(f"                    md5={raw_md5}  lines={raw_lines}")

        # reconstruct the CC-native source dir from the original project cwd
        project_path = PARAGENT / d.name          # where claude ran (cwd)
        encoded = str(project_path).replace("/", "-").replace("_", "-")
        cc_dir = CC_ROOT / encoded
        print(f"  expected CC dir : {cc_dir}")

        found = None
        if cc_dir.is_dir():
            cands = sorted(cc_dir.glob("*.jsonl"), key=lambda p: p.stat().st_mtime, reverse=True)
            for c in cands:
                tag = "  <-- IDENTICAL (md5 match)" if md5(c) == raw_md5 else "  (md5 differs)"
                print(f"  CC-native source: {c}{tag}")
                if md5(c) == raw_md5 and found is None:
                    found = c
            if not cands:
                print("  CC-native source: (dir exists but no .jsonl inside)")
        else:
            print("  CC-native source: (expected dir not present)")

        if found is None:
            # fallback: search every ~/.claude transcript by content hash
            if cc_md5 is None:
                cc_md5 = {}
                for p in glob.glob(str(CC_ROOT / "*" / "*.jsonl")):
                    try:
                        cc_md5.setdefault(md5(p), p)
                    except OSError:
                        pass
            hit = cc_md5.get(raw_md5)
            if hit:
                print(f"  [fallback md5 scan] IDENTICAL file found at: {hit}")
                found = hit
            else:
                print("  [fallback md5 scan] no identical transcript found in ~/.claude/projects")

        print(f"  VERDICT         : {'PROVEN — raw_trace.jsonl == a real ~/.claude transcript' if found else 'NOT FOUND in ~/.claude (source may have been cleaned)'}")
        print()


if __name__ == "__main__":
    main()
