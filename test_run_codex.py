#!/usr/bin/env python3
"""Tests for run_codex.py (mirrors test_run_claude.py).

By default only the offline tests run (fast, no Codex run, no network). They
exercise the live-event renderer and the full archive pipeline using a
synthetic Codex event trace.

To also run the end-to-end test (a real `run_codex.py` run that needs
OPENAI_API_KEY in .env + network + the Codex runtime), which LEAVES its
artifacts for you to inspect:

    RUN_CODEX_E2E=1 python test_run_codex.py
    RUN_CODEX_E2E=1 RUN_CODEX_E2E_MODEL=gpt-5.5 pytest -s test_run_codex.py

Run:  python test_run_codex.py     (or: pytest test_run_codex.py)
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import run_codex as rc


def _synthetic_codex_trace():
    """A metadata line + events shaped like run_codex.py's output."""
    return [
        {"recordType": "metadata", "agent": "codex", "run_name": "t", "model": "gpt-5.5",
         "prompt": "do the task", "final_response": "FINAL codex answer.",
         "usage": {"inputTokens": 10, "outputTokens": 5}},
        {"recordType": "event", "seq": 0, "method": "thread/started", "thread": {"id": "t1"}},
        {"recordType": "event", "seq": 1, "method": "item/started", "startedAtMs": 0,
         "item": {"id": "i1", "type": "reasoning", "text": "think"}},
        {"recordType": "event", "seq": 2, "method": "item/completed", "completedAtMs": 2000,
         "item": {"id": "i1", "type": "reasoning", "text": "think"}},
        {"recordType": "event", "seq": 3, "method": "item/completed", "completedAtMs": 8000,
         "item": {"id": "i2", "type": "commandExecution", "command": "echo hi",
                  "aggregatedOutput": "hi", "exitCode": 0, "durationMs": 6000}},
        {"recordType": "event", "seq": 4, "method": "item/completed", "completedAtMs": 9000,
         "item": {"id": "i3", "type": "agentMessage", "text": "FINAL codex answer."}},
        {"recordType": "event", "seq": 5, "method": "turn/completed",
         "turn": {"id": "tr1", "status": "completed"}},
    ]


def test_render_codex_record_handles_all_event_types():
    """The live renderer must not raise on any known event/item shape."""
    samples = [
        {"method": "thread/started", "thread": {"id": "t1"}},
        {"method": "item/completed", "item": {"type": "reasoning", "text": "plan"}},
        {"method": "item/completed", "item": {"type": "agentMessage", "text": "hi"}},
        {"method": "item/completed", "item": {"type": "commandExecution",
                                              "command": "ls", "aggregatedOutput": "a", "exitCode": 1}},
        {"method": "item/completed", "item": {"type": "fileChange", "changes": [{"path": "x"}]}},
        {"method": "item/completed", "item": {"type": "mcpToolCall", "tool": "search", "arguments": {}}},
        {"method": "item/completed", "item": {"type": "error", "message": "boom"}},
        {"method": "turn/completed", "turn": {"status": "completed"}},
        {"method": "sdk/error", "error": "kaboom"},
        {"method": "thread/tokenUsage/updated"},   # unhandled → no-op, must not raise
    ]
    for rec in samples:
        rc.render_codex_record(rec)   # raises on failure → test fails


def test_archive_run_codex_offline():
    """Full archive pipeline on a synthetic trace (no real Codex run)."""
    parent = Path(tempfile.mkdtemp(prefix="codex_test_"))
    try:
        folder = parent / "nomatch_demo_sf1"          # non-task name → trials skipped
        folder.mkdir()
        (folder / "task.md").write_text("x")
        (folder / "db.duckdb").write_text("dummy")

        out_file = parent / "t.jsonl"
        out_file.write_text("\n".join(json.dumps(r) for r in _synthetic_codex_trace()))
        shutil.copy(out_file, folder / out_file.name)  # emulate main()'s kept <name>.jsonl

        rc.archive_run_codex(folder, out_file, "FINAL codex answer.", "t")

        moved = parent / "projects" / folder.name
        assert not folder.exists(), "original project dir should have been moved away"
        assert moved.is_dir()
        assert (moved / "raw_trace.jsonl").is_file()
        assert (moved / "t.jsonl").is_file(), "the <name>.jsonl copy should be kept"
        assert not (moved / "db.duckdb").exists(), "db.duckdb should be deleted"
        ttxt = (moved / "time.txt").read_text()
        assert "End-to-End" in ttxt, "time.txt missing latency breakdown"
        assert "FINAL codex answer." in ttxt, "time.txt missing final answer"
    finally:
        shutil.rmtree(parent, ignore_errors=True)


def test_parse_trace_rollout_classification():
    """The rollout parser (parse_trace.py) classifies a native Codex rollout
    correctly: user_message→user, agent_message→llm, exec_command/apply_patch→
    tool, and e2e anchored on task_complete.duration_ms."""
    import parse_trace as pt
    recs = [
        {"timestamp": "2026-06-11T08:10:42.5Z", "type": "session_meta", "payload": {"id": "s1"}},
        {"timestamp": "2026-06-11T08:10:42.5Z", "type": "event_msg",
         "payload": {"type": "task_started", "turn_id": "t1"}},
        {"timestamp": "2026-06-11T08:10:42.5Z", "type": "turn_context",
         "payload": {"turn_id": "t1", "model": "gpt-5.5"}},
        {"timestamp": "2026-06-11T08:10:42.6Z", "type": "event_msg",
         "payload": {"type": "user_message", "message": "do it"}},
        {"timestamp": "2026-06-11T08:10:45.6Z", "type": "event_msg",
         "payload": {"type": "agent_message", "message": "working on it", "phase": "commentary"}},
        {"timestamp": "2026-06-11T08:10:46.2Z", "type": "response_item",
         "payload": {"type": "function_call", "name": "exec_command",
                     "arguments": "{\"cmd\": \"ls\"}", "call_id": "c1"}},
        {"timestamp": "2026-06-11T08:10:48.4Z", "type": "response_item",
         "payload": {"type": "function_call_output", "call_id": "c1",
                     "output": "Process exited with code 0\nOutput:\nx\n"}},
        {"timestamp": "2026-06-11T08:10:48.5Z", "type": "response_item",
         "payload": {"type": "custom_tool_call", "name": "apply_patch",
                     "input": "*** Begin Patch\n...", "call_id": "c2"}},
        {"timestamp": "2026-06-11T08:10:49.7Z", "type": "response_item",
         "payload": {"type": "custom_tool_call_output", "call_id": "c2", "output": "Exit code: 0\n"}},
        {"timestamp": "2026-06-11T08:10:53.6Z", "type": "event_msg",
         "payload": {"type": "task_complete", "turn_id": "t1",
                     "last_agent_message": "done", "duration_ms": 11000}},
    ]
    assert pt.is_codex_rollout(recs)
    steps = pt.build_steps_codex_rollout(recs)
    kinds = [s["kind"] for s in steps]
    assert kinds.count("user") == 1
    assert kinds.count("llm") == 1
    assert kinds.count("tool") == 2
    names = [list(s["uses"].values())[0]["name"] for s in steps if s["kind"] == "tool"]
    assert names == ["Bash", "apply_patch"], names
    lat = pt.compute_latency_codex_rollout(recs, steps)
    assert lat["e2e_s"] == 11.0, lat            # anchored on duration_ms
    assert lat["tool_s"] > 0 and lat["llm_s"] > 0


def test_end_to_end_real_codex():
    """Opt-in: a real run_codex.py run through the full pipeline.

    Gated behind RUN_CODEX_E2E=1 (needs OPENAI_API_KEY in .env + network + the
    Codex runtime). Uses a throwaway temp workspace with a non-task project name
    so the trials/ copy is skipped and the repo's tasks/ is untouched. Artifacts
    are left for inspection; their paths are printed at the end.
    """
    if os.environ.get("RUN_CODEX_E2E") != "1":
        print("skip test_end_to_end_real_codex (set RUN_CODEX_E2E=1 to run)")
        return

    model = os.environ.get("RUN_CODEX_E2E_MODEL", "gpt-5.5")
    workspace = Path(tempfile.mkdtemp(prefix="run_codex_e2e_"))
    proj = workspace / "e2e_codex_demo_sf1"
    proj.mkdir(parents=True)
    # A multi-step task so the trace has diverse item types (reasoning, multiple
    # commandExecution + fileChange, agentMessage) — exercises the codex parser.
    (proj / "task.md").write_text(
        "Do the following, step by step:\n"
        "1. Create a file fib.py that prints the first 15 Fibonacci numbers (one per line).\n"
        "2. Run fib.py.\n"
        "3. Create stats.txt containing the SUM of those 15 numbers.\n"
        "4. Run a command to show stats.txt.\n"
        "5. Report the 15th Fibonacci number and the sum.\n"
    )
    (proj / "db.duckdb").write_text("dummy-db-bytes\n")

    name = "e2e_codex_demo"
    subprocess.run(
        [sys.executable, str(Path(rc.__file__)), str(proj), "--name", name, "--model", model],
        check=True,
    )

    moved = workspace / "projects" / proj.name
    assert not proj.exists(), "original project dir should have been moved away"
    assert moved.is_dir(), f"expected moved project at {moved}"
    assert not (moved / "db.duckdb").exists(), "db.duckdb should be deleted"
    assert (moved / "raw_trace.jsonl").is_file(), "raw_trace.jsonl missing"
    assert (moved / f"{name}.jsonl").is_file(), "the <name>.jsonl copy should be kept"
    assert (moved / "time.txt").is_file(), "time.txt missing"
    assert (rc.TRACES_DIR / f"{name}.jsonl").is_file(), "canonical trace missing in traces/"

    # The parser must have classified a real multi-tool trace.
    import re
    ttxt = (moved / "time.txt").read_text()
    llm_steps = int(re.search(r"LLM steps\s*:\s*(\d+)", ttxt).group(1))
    tool_steps = int(re.search(r"Tool steps\s*:\s*(\d+)", ttxt).group(1))
    assert llm_steps >= 1, f"expected >=1 LLM step, got {llm_steps}"
    assert tool_steps >= 1, f"expected >=1 tool step (commands/file writes), got {tool_steps}"

    print(f"\n  parser saw {llm_steps} LLM / {tool_steps} tool steps")
    print("--- e2e artifacts (left for inspection) ---")
    print(f"  project dir : {moved}")
    print(f"  raw_trace   : {moved / 'raw_trace.jsonl'}")
    print(f"  time.txt    : {moved / 'time.txt'}")
    print(f"  traces/     : {rc.TRACES_DIR / f'{name}.jsonl'}")


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in fns:
        fn()
        print(f"ok  {fn.__name__}")
    print(f"\n{len(fns)} passed")
