#!/usr/bin/env python3
"""
Integration test for runner.py's --bash-default-timeout-ms (x) /
--bash-max-timeout-ms (y) args.

It validates the *real* Claude Code behavior: in ``claude -p`` (assistant)
mode with backgrounding enabled (default), a foreground Bash command is
moved to the BACKGROUND when it reaches its effective timeout (it is NOT
killed). The effective timeout is:

    eff = clamp(requested_timeout or x, upper = max(x, y))

i.e. a command with no explicit ``timeout`` uses x; a command that requests
``timeout`` is honored but capped at y (the ceiling).

For each case we:
  1. Make a fresh project dir with .claude/settings.json carrying
     BASH_DEFAULT_TIMEOUT_MS=x and BASH_MAX_TIMEOUT_MS=y (built by
     runner._build_settings, the code under test).
  2. Run ``claude -p`` with a directive prompt: run exactly one Bash call
     (a silent busy-wait of D seconds), optionally with a requested timeout T.
  3. Read the CC conversation trace, find the FIRST Bash tool call, and
     measure: did it background?  how long did it block the foreground?
  4. Classify against the predicted mechanism using the *actual* (D, T) the
     model ran -- robust to the model deviating from the prompt.

Defaults: x=4000ms, y=10000ms, model=haiku.  Run: python tasks/test_bash_timeout.py
"""
import argparse
import importlib.util
import json
import re
import shutil
import subprocess
import sys
import uuid
from datetime import datetime
from pathlib import Path

# ── load runner._build_settings (the code under test) ───────────────────────────
_RUNNER = Path(__file__).parent / "runner.py"
_spec = importlib.util.spec_from_file_location("runner", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

BG_MARKER = "Command running in background with ID"
TEST_ROOT = Path("/tmp/bash_timeout_test")


# ── busy-wait helper dropped into each project dir ──────────────────────────────
BUSY_PY = """\
import sys, time
d = float(sys.argv[1])
t0 = time.time()
while time.time() - t0 < d:
    pass
print("BUSY_DONE", round(time.time() - t0, 2), "s")
"""


def _build_prompt(duration_s: float, timeout_ms: int | None) -> str:
    cmd = f"python3 busy.py {duration_s}"
    lines = [
        "Make EXACTLY ONE tool call and nothing else.",
        f"Call the Bash tool with this exact command: {cmd}",
    ]
    if timeout_ms is not None:
        lines.append(
            f"Set the Bash tool's `timeout` parameter to exactly {timeout_ms} "
            "(milliseconds)."
        )
    else:
        lines.append("Do NOT set the `timeout` parameter at all.")
    lines.append(
        "As soon as that single tool call returns -- even if the result says "
        "the command is running in the background -- reply with just the word "
        "DONE and stop. Make no further tool calls."
    )
    return "\n".join(lines)


def _cc_projects_dir(project_dir: Path) -> Path:
    # Claude Code encodes the project path by replacing every non-alphanumeric
    # char (including '_' and '.') with '-'.
    encoded = re.sub(r"[^A-Za-z0-9]", "-", str(project_dir.resolve()))
    return Path.home() / ".claude" / "projects" / encoded


def _cc_trace_path(project_dir: Path) -> Path | None:
    cc_dir = _cc_projects_dir(project_dir)
    if not cc_dir.exists():
        return None
    jsonls = sorted(cc_dir.glob("*.jsonl"), key=lambda p: p.stat().st_mtime, reverse=True)
    return jsonls[0] if jsonls else None


def _parse_ts(o: dict):
    t = o.get("timestamp")
    if not t and isinstance(o.get("message"), dict):
        t = o["message"].get("timestamp")
    if not t:
        return None
    try:
        return datetime.fromisoformat(t.replace("Z", "+00:00"))
    except Exception:
        return None


def _first_bash_call(trace_path: Path):
    """Return (requested_timeout_ms, foreground_seconds, backgrounded_bool) for
    the first Bash tool_use in the trace, or None if not found."""
    lines = trace_path.read_text().splitlines()
    objs = []
    for l in lines:
        try:
            objs.append(json.loads(l))
        except Exception:
            objs.append(None)

    for i, o in enumerate(objs):
        if o is None:
            continue
        s = json.dumps(o)
        if '"name":"Bash"' not in s and '"name": "Bash"' not in s:
            continue
        # extract the tool_use block + its id
        tool_id = None
        req_timeout = None

        def find_use(x):
            nonlocal tool_id, req_timeout
            if isinstance(x, dict):
                if x.get("type") == "tool_use" and x.get("name") == "Bash":
                    tool_id = x.get("id")
                    req_timeout = (x.get("input") or {}).get("timeout")
                for v in x.values():
                    find_use(v)
            elif isinstance(x, list):
                for v in x:
                    find_use(v)

        find_use(o)
        if tool_id is None:
            continue
        t_use = _parse_ts(o)

        # find the matching tool_result (by tool_use_id) in a later line
        for j in range(i + 1, len(objs)):
            oj = objs[j]
            if oj is None:
                continue

            result_text = []
            matched = {"hit": False}

            def find_res(x):
                if isinstance(x, dict):
                    if x.get("type") == "tool_result" and x.get("tool_use_id") == tool_id:
                        matched["hit"] = True
                        c = x.get("content")
                        if isinstance(c, str):
                            result_text.append(c)
                        elif isinstance(c, list):
                            for it in c:
                                if isinstance(it, dict) and it.get("type") == "text":
                                    result_text.append(it.get("text", ""))
                    for v in x.values():
                        find_res(v)
                elif isinstance(x, list):
                    for v in x:
                        find_res(v)

            find_res(oj)
            if matched["hit"]:
                t_res = _parse_ts(oj)
                fg = (t_res - t_use).total_seconds() if (t_use and t_res) else None
                bg = any(BG_MARKER in t for t in result_text)
                return {"req_timeout_ms": req_timeout, "fg_seconds": fg,
                        "backgrounded": bg, "result_text": " ".join(result_text)[:120]}
        # tool_use with no result found
        return {"req_timeout_ms": req_timeout, "fg_seconds": None,
                "backgrounded": None, "result_text": "<no result found>"}
    return None


def run_case(case: dict, x: int, y: int, model: str, proc_timeout: int) -> dict:
    cid = case["id"]
    proj = TEST_ROOT / cid
    shutil.rmtree(proj, ignore_errors=True)
    # Clear the persistent CC conversation dir so we never read a stale trace
    # from a previous run of the same case id.
    shutil.rmtree(_cc_projects_dir(proj), ignore_errors=True)
    proj.mkdir(parents=True)
    (proj / "busy.py").write_text(BUSY_PY)

    # write project-local .claude/settings.json via the code under test
    settings = json.loads(runner._build_settings(
        proj, port=None, bash_default_timeout_ms=x, bash_max_timeout_ms=y,
    ))
    (proj / ".claude").mkdir()
    (proj / ".claude" / "settings.json").write_text(json.dumps(settings, indent=2))

    prompt = _build_prompt(case["duration_s"], case.get("timeout_ms"))
    cmd = [
        "claude", "-p", prompt,
        "--permission-mode", "dontAsk",
        "--model", model,
        "--session-id", str(uuid.uuid4()),
    ]
    try:
        subprocess.run(cmd, cwd=proj, capture_output=True, text=True, timeout=proc_timeout)
    except subprocess.TimeoutExpired:
        pass  # bg command may keep the process alive; trace is still written

    trace = _cc_trace_path(proj)
    if trace is None:
        return {**case, "status": "NO_TRACE"}

    info = _first_bash_call(trace)
    if info is None:
        return {**case, "status": "NO_BASH_CALL"}

    # ── predict from the ACTUAL (duration, requested timeout) ────────────────────
    req = info["req_timeout_ms"]
    eff_ms = (req if req else x)
    eff_ms = min(eff_ms, max(x, y))           # ceiling clamp
    dur_ms = case["duration_s"] * 1000
    pred_bg = dur_ms >= eff_ms
    pred_fg_s = (eff_ms if pred_bg else dur_ms) / 1000.0

    act_bg = info["backgrounded"]
    act_fg = info["fg_seconds"]

    tol = 2.5
    bg_ok = (act_bg == pred_bg)
    fg_ok = (act_fg is not None) and (abs(act_fg - pred_fg_s) <= tol)
    status = "PASS" if (bg_ok and fg_ok) else "FAIL"

    return {
        **case,
        "status": status,
        "req_timeout_ms": req,
        "eff_ms": eff_ms,
        "pred_bg": pred_bg, "act_bg": act_bg,
        "pred_fg_s": round(pred_fg_s, 2),
        "act_fg_s": round(act_fg, 2) if act_fg is not None else None,
        "result_text": info["result_text"],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--x", type=int, default=4000, help="BASH_DEFAULT_TIMEOUT_MS")
    ap.add_argument("--y", type=int, default=10000, help="BASH_MAX_TIMEOUT_MS")
    ap.add_argument("--model", default="haiku")
    ap.add_argument("--proc-timeout", type=int, default=60)
    ap.add_argument("--only", default=None, help="run a single case id")
    args = ap.parse_args()
    x, y = args.x, args.y

    # Cases (durations in s; timeout_ms = what we ASK the model to set).
    # Predictions are recomputed from what the model ACTUALLY ran.
    cases = [
        # 3: dur > x, no explicit timeout -> bg at x
        {"id": "c3_dur_gt_x_noT",      "duration_s": 7,  "timeout_ms": None, "note": "dur>x, no T -> bg@x"},
        # 4: dur < x, no explicit timeout -> complete
        {"id": "c4_dur_lt_x_noT",      "duration_s": 2,  "timeout_ms": None, "note": "dur<x, no T -> complete"},
        # 5: dur > y, no explicit timeout -> bg at x (y irrelevant!)
        {"id": "c5_dur_gt_y_noT",      "duration_s": 13, "timeout_ms": None, "note": "dur>y, no T -> bg@x (NOT y)"},
        # 6a: dur & T both in (x,y), dur>T -> bg at T
        {"id": "c6a_T_in_xy_durGtT",   "duration_s": 8,  "timeout_ms": 6000, "note": "x<T<y, dur>T -> bg@T"},
        # 6b: dur & T both in (x,y), dur<T -> complete
        {"id": "c6b_T_in_xy_durLtT",   "duration_s": 5,  "timeout_ms": 8000, "note": "x<T<y, dur<T -> complete"},
        # 7: dur > y, T in (x,y) -> bg at T
        {"id": "c7_dur_gt_y_T_in_xy",  "duration_s": 13, "timeout_ms": 7000, "note": "dur>y, x<T<y -> bg@T"},
        # 8: dur > y, T > y -> bg at y (clamped)
        {"id": "c8_dur_gt_y_T_gt_y",   "duration_s": 13, "timeout_ms": 15000, "note": "dur>y, T>y -> bg@y (clamp)"},
        # 9 (extra): T < x -> bg at T (no floor at x)
        {"id": "c9_T_lt_x",            "duration_s": 5,  "timeout_ms": 2000, "note": "T<x, dur>T -> bg@T"},
    ]
    if args.only:
        cases = [c for c in cases if c["id"] == args.only]

    print(f"=== Bash timeout test: x(default)={x}ms  y(max)={y}ms  model={args.model} ===\n")
    results = []
    for c in cases:
        print(f"[run] {c['id']:24s} {c['note']}")
        r = run_case(c, x, y, args.model, args.proc_timeout)
        results.append(r)
        print(f"      -> status={r['status']}  actualT={r.get('req_timeout_ms')}  "
              f"eff={r.get('eff_ms')}  bg pred/act={r.get('pred_bg')}/{r.get('act_bg')}  "
              f"fg pred/act={r.get('pred_fg_s')}/{r.get('act_fg_s')}s")
        if r["status"] not in ("PASS",):
            print(f"      result: {r.get('result_text')}")
        print()

    npass = sum(1 for r in results if r["status"] == "PASS")
    print(f"=== {npass}/{len(results)} PASS ===")
    for r in results:
        if r["status"] != "PASS":
            print(f"  - {r['id']}: {r['status']}")
    sys.exit(0 if npass == len(results) else 1)


if __name__ == "__main__":
    main()
