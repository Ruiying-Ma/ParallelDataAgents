#!/usr/bin/env python3
"""Tests for run_claude.py.

By default only the pure-helper unit tests run (fast, offline, no `claude`).

To also run the end-to-end test (a real `claude -p` run that exercises the
full archive pipeline and LEAVES its artifacts for you to inspect):

    RUN_CLAUDE_E2E=1 python test_run_claude.py
    RUN_CLAUDE_E2E=1 RUN_CLAUDE_E2E_MODEL=opus pytest -s test_run_claude.py

Run:  python test_run_claude.py     (or: pytest test_run_claude.py)
"""
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import run_claude as rc


def test_final_answer_from_trace():
    """final_answer_from_trace returns the LAST assistant text block."""
    records = [
        {"type": "user", "message": {"content": "do it"}},
        {"type": "assistant", "message": {"content": [{"type": "text", "text": "first"}]}},
        {"type": "assistant", "message": {"content": [
            {"type": "tool_use", "name": "Bash"}]}},          # no text → ignored
        {"type": "assistant", "message": {"content": [{"type": "text", "text": "FINAL answer"}]}},
        {"type": "user", "message": {"content": [{"type": "tool_result"}]}},  # not assistant
    ]
    with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as f:
        for r in records:
            f.write(json.dumps(r) + "\n")
        path = Path(f.name)
    try:
        assert rc.final_answer_from_trace(path) == "FINAL answer"
    finally:
        path.unlink()


def test_resolve_trials_dir_longest_prefix():
    """A project name resolves to tasks/<task>/trials/, preferring the LONGEST
    matching task (so ..._hard isn't shadowed by its base task)."""
    base = rc.resolve_trials_dir(
        Path("/x/habitual_returner_discovery_vanilla_cmpr_sf1_sonnet_260101_000000"))
    hard = rc.resolve_trials_dir(
        Path("/x/habitual_returner_discovery_hard_vanilla_cmpr_sf1_sonnet_260101_000000"))
    assert base is not None and base.parent.parent.name == "habitual_returner_discovery"
    assert base.name.endswith("260101_000000")
    assert hard is not None and hard.parent.parent.name == "habitual_returner_discovery_hard"


def test_resolve_trials_dir_no_match():
    """An unknown task name yields None (archive_run then skips the trials copy)."""
    assert rc.resolve_trials_dir(Path("/x/totally_unknown_task_sf1")) is None


def test_find_cc_native_trace_missing_is_none():
    """No encoded dir on disk → None (graceful, no exception)."""
    assert rc.find_cc_native_trace(Path("/nonexistent/project_dir_xyz")) is None


def test_end_to_end_real_claude():
    """Opt-in: a real `claude -p` run through the full archive pipeline.

    Gated behind RUN_CLAUDE_E2E=1 (it spends tokens and needs auth). Runs in a
    throwaway temp workspace with a non-task project name, so the trials/ copy
    is gracefully skipped and nothing in the repo's tasks/ is touched. The
    artifacts are intentionally NOT cleaned up — their paths are printed at the
    end so you can inspect the project dir and traces.
    """
    if os.environ.get("RUN_CLAUDE_E2E") != "1":
        print("skip test_end_to_end_real_claude (set RUN_CLAUDE_E2E=1 to run)")
        return

    model = os.environ.get("RUN_CLAUDE_E2E_MODEL", "sonnet")
    workspace = Path(tempfile.mkdtemp(prefix="run_claude_e2e_"))
    # Non-task prefix → resolve_trials_dir returns None → trials copy skipped.
    proj = workspace / "e2e_demo_vanilla_cmpr_sf1_sonnet_260101_000000"
    proj.mkdir(parents=True)
    (proj / "task.md").write_text("Reply with exactly: E2E-OK and nothing else.\n")
    (proj / "db.duckdb").write_text("dummy-db-bytes\n")

    name = "e2e_demo"
    subprocess.run(
        [sys.executable, str(Path(rc.__file__)), str(proj), "--name", name, "--model", model],
        check=True,
    )

    moved = workspace / "projects" / proj.name      # step 5 destination
    raw = moved / "raw_trace.jsonl"
    time_txt = moved / "time.txt"
    otlp = rc.TRACES_DIR / f"{name}.jsonl"

    assert not proj.exists(), "original project dir should have been moved away"
    assert moved.is_dir(), f"expected moved project at {moved}"
    assert not (moved / "db.duckdb").exists(), "db.duckdb should be deleted"
    assert raw.is_file(), "raw_trace.jsonl missing"
    assert time_txt.is_file(), "time.txt missing"
    assert "End-to-End" in time_txt.read_text(), "time.txt missing latency breakdown"
    # raw_trace.jsonl is the CC native conversation trace (has assistant records)
    types = {json.loads(l).get("type") for l in raw.read_text().splitlines() if l.strip()}
    assert "assistant" in types, f"raw_trace.jsonl not CC native (types={types})"
    assert otlp.is_file(), "OTLP trace missing in traces/"

    print("\n--- e2e artifacts (left for inspection) ---")
    print(f"  project dir : {moved}")
    print(f"  CC trace    : {raw}")
    print(f"  time.txt    : {time_txt}")
    print(f"  raw_trace.html: {moved / 'raw_trace.html'}")
    print(f"  OTLP trace  : {otlp}")


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in fns:
        fn()
        print(f"ok  {fn.__name__}")
    print(f"\n{len(fns)} passed")
