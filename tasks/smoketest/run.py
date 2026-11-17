#!/usr/bin/env python3
"""Tiny smoke-test task to verify the agent pipeline end-to-end.

It exercises everything run_claude.py / run_codex.py (and runner.py's --agent
delegation) do, but with a trivial few-second / few-token task so you can sanity
-check after changing those files — instead of running a heavy real task.

Setup writes a one-line task.md (create result.txt) and a tiny dummy db.duckdb
(so the pipeline's db-deletion step is exercised). After a run you should see:
    tasks/smoketest/trials/smoketest_vanilla_<prompt>_sf<sf>_<model>_<ts>/
        result.txt        (the agent's deliverable: SMOKE-OK)
        raw_trace.jsonl   (CC-native for claude / native rollout for codex)
        time.txt          (parse_trace breakdown + final answer)
        raw_trace.html
        task.md
    ~/paragent_projects/projects/<same name>/   (db.duckdb deleted)

Usage:
    python tasks/smoketest/run.py --agent claude --mode vanilla \
        --vanilla-prompt cmpr --sf 1 --model claude-opus-4-7 --run_id 0
    python tasks/smoketest/run.py --agent codex --mode vanilla \
        --vanilla-prompt cmpr --sf 1 --model gpt-5.5 --run_id 0

    # set up the project only (no agent run), to inspect the layout:
    python tasks/smoketest/run.py --agent claude --mode vanilla \
        --vanilla-prompt cmpr --sf 1 --model claude-opus-4-7 --interactive
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from runner import run_task

TASK_NAME = "smoketest"


def setup(project_dir: Path, mode: str, sf: str, vanilla_prompt: str) -> None:
    # The task is identical regardless of mode / sf / vanilla_prompt — those args
    # only exist so this task plugs into the standard runner CLI. We ignore them.
    (project_dir / "task.md").write_text(
        "Create a file named `result.txt` in the current working directory whose "
        "entire contents are exactly:\n\nSMOKE-OK\n\n"
        "Then briefly confirm you created it and stop. Do nothing else.\n"
    )
    # A tiny stand-in db.duckdb so the pipeline's db-deletion step has something
    # to delete (no real TPC-DS database needed for a smoke test).
    (project_dir / "db.duckdb").write_bytes(b"dummy smoketest db\n")


if __name__ == "__main__":
    run_task(
        task_name=TASK_NAME,
        setup_fn=setup,
        valid_modes=["vanilla", "duckloop"],
        result_files=["result.txt"],
        description=__doc__,
    )
