#!/usr/bin/env python3
"""Move completed claude runs from results/ into tasks/<task>/trials/, codex-style.

For each claude run dir  results/<task>/<setting>/claude-opus-4-7/run_*/  it:
  1. determines the CC-native conversation trace and the OTLP trace (handles both
     the already-reorganized layout -- raw_trace.jsonl=CC, otlp_trace.jsonl=OTLP --
     and the raw runner layout -- raw_trace.jsonl=OTLP, CC trace in the archived
     project dir found via the OTLP metadata "folder").
  2. builds trials dir name  correlated_pairs_<setting>_claude-opus-4-7_<finish>
     where <finish> is the run end_time (OTLP metadata) in LOCAL time, yymmdd_hhmmss.
  3. writes into tasks/<task>/trials/<name>/:  raw_trace.jsonl (CC), otlp_trace.jsonl,
     the deliverables, raw_trace.html, and time.txt (parse_trace.py output + the
     agent's final answer = last assistant message).
  4. removes the now-empty results run dir (and empty parents).

Skips a run whose CC trace can't be located yet (e.g. still running / not archived).
Idempotent: once moved, the source results dir is gone, so re-running is a no-op.
"""
import json
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path

REPO_ROOT = Path(__file__).parent
RESULTS = REPO_ROOT / "results"
PARSE_TRACE = REPO_ROOT / "parse_trace.py"
ARCHIVE = Path.home() / "paragent_projects" / "archive"
MODEL = "claude-opus-4-7"


def records(path):
    out = []
    for line in path.read_text().splitlines():
        line = line.strip()
        if line:
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return out


def is_cc_native(path):
    rs = records(path)
    if not rs:
        return False
    r = rs[0]
    if "recordType" in r:
        return False
    if r.get("type") in ("session_meta", "turn_context", "event_msg", "response_item"):
        return False
    return r.get("type") is not None


def is_otlp(path):
    rs = records(path)
    return bool(rs) and rs[0].get("recordType") in ("metadata", "span", "log")


def otlp_metadata(path):
    for r in records(path):
        if r.get("recordType") == "metadata":
            return r
    return {}


def final_answer(cc_path):
    """Text of the last assistant message in a CC-native trace."""
    last = ""
    for r in records(cc_path):
        if r.get("type") != "assistant":
            continue
        c = r.get("message", {}).get("content", "")
        if isinstance(c, str):
            txt = c
        elif isinstance(c, list):
            txt = "\n".join(b.get("text", "") for b in c
                            if isinstance(b, dict) and b.get("type") == "text")
        else:
            txt = ""
        if txt.strip():
            last = txt
    return last


def finish_stamp(meta):
    end = meta.get("end_time")
    if not end:
        return None
    dt = datetime.fromisoformat(end.replace("Z", "+00:00")).astimezone()  # -> local
    return dt.strftime("%y%m%d_%H%M%S")


def write_time_txt(trials_dir):
    raw = trials_dir / "raw_trace.jsonl"
    proc = subprocess.run(
        [sys.executable, str(PARSE_TRACE), str(raw), "-o", str(trials_dir / "raw_trace.html")],
        capture_output=True, text=True,
    )
    latency = "".join(l + "\n" for l in proc.stdout.splitlines()
                      if not l.startswith("Written → "))
    with open(trials_dir / "time.txt", "w") as tf:
        tf.write(f"$ python {PARSE_TRACE} {raw}\n")
        tf.write(latency)
        if proc.stderr.strip():
            tf.write(proc.stderr)
        tf.write("\n" + final_answer(raw).rstrip() + "\n")


def main():
    if not RESULTS.is_dir():
        print(f"[move] no results dir at {RESULTS}")
        return
    run_dirs = sorted({p for p in RESULTS.glob("*/*/*/run_*") if p.is_dir()})
    if not run_dirs:
        print("[move] no run dirs found")
        return

    for d in run_dirs:
        # path: results/<task>/<setting>/<model>/run_*/
        model_dir = d.parent
        setting_dir = model_dir.parent
        task = setting_dir.parent.name
        setting = setting_dir.name
        rel = d.relative_to(RESULTS)

        if model_dir.name != MODEL:
            print(f"[skip] {rel}: model dir is {model_dir.name}, not {MODEL}")
            continue

        raw = d / "raw_trace.jsonl"
        if not raw.is_file():
            print(f"[skip] {rel}: no raw_trace.jsonl")
            continue

        # Resolve CC-native source + OTLP source (+ metadata for end_time).
        cc_src = otlp_src = None
        if is_cc_native(raw):
            cc_src = raw
            otlp_src = d / "otlp_trace.jsonl"
            if not otlp_src.is_file():
                otlp_src = None
        elif is_otlp(raw):
            otlp_src = raw
            folder = otlp_metadata(raw).get("folder", "")
            cand = ARCHIVE / Path(folder).name / "raw_trace.jsonl" if folder else None
            if cand and cand.is_file() and is_cc_native(cand):
                cc_src = cand
        if cc_src is None:
            print(f"[skip] {rel}: CC-native trace not found yet (run still in progress / not archived?)")
            continue

        meta = otlp_metadata(otlp_src) if otlp_src else {}
        stamp = finish_stamp(meta)
        if not stamp:
            print(f"[warn] {rel}: no end_time in OTLP metadata; cannot stamp folder")
            continue

        trials_dir = REPO_ROOT / "tasks" / task / "trials" / f"{task}_{setting}_{MODEL}_{stamp}"
        if trials_dir.exists():
            print(f"[skip] {rel}: target already exists: {trials_dir.name}")
            continue
        trials_dir.mkdir(parents=True)

        # raw_trace.jsonl = CC-native; otlp_trace.jsonl = OTLP
        shutil.copy2(cc_src, trials_dir / "raw_trace.jsonl")
        if otlp_src:
            shutil.copy2(otlp_src, trials_dir / "otlp_trace.jsonl")
        # deliverables / any other files in the run dir (not the trace files)
        for f in d.iterdir():
            if f.is_file() and f.name not in ("raw_trace.jsonl", "otlp_trace.jsonl"):
                shutil.copy2(f, trials_dir / f.name)

        write_time_txt(trials_dir)

        # remove the source results run dir + empty parents up to results/<task>
        shutil.rmtree(d)
        for p in (model_dir, setting_dir):
            if p.is_dir() and not any(p.iterdir()):
                p.rmdir()
        print(f"[ok]   {rel}  ->  tasks/{task}/trials/{trials_dir.name}")


if __name__ == "__main__":
    main()
