#!/usr/bin/env python3
"""
Project setup for item_temporal_gap_similarity.

Creates a project folder containing:
    db.duckdb        — copy of tpcds/databases/base_sf{sf}.duckdb
    task.md          — task description (vanilla or duckloop variant)
    similarity.sql   — parameterised SQL template for sim(X, Y)

When ``--mode duckloop`` is selected, ``runner.run_task`` additionally
assembles a ``duckloop/`` package and ``duckloop_readme.md`` into the
project directory based on the ``--materialize`` / ``--parallel`` /
``--sample`` flags. See ``tasks/runner.py``.

Usage:
    python run.py --mode <vanilla|duckloop> --sf <sf> --model <model> --run_id <id>
                  [--materialize temp_table|perm_table]
                  [--parallel batched] [--sample multi_ratio]
                  [--interactive]
"""
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from runner import REPO_ROOT, PROJECTS_DIR, run_task

TASK_NAME = "item_temporal_gap_similarity"
TASK_DIR  = Path(__file__).parent


def setup(project_dir: Path, mode: str, sf: str, vanilla_prompt: str) -> None:
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not db_src.exists():
        raise FileNotFoundError(f"Database not found: {db_src}")
    shutil.copy2(db_src, project_dir / "db.duckdb")

    task_src = TASK_DIR / (f"task_vanilla_{vanilla_prompt}.md" if mode == "vanilla" else "task.md")
    if not task_src.exists():
        raise FileNotFoundError(f"Task file not found: {task_src}")
    shutil.copy2(task_src, project_dir / "task.md")

    shutil.copy2(TASK_DIR / "similarity.sql", project_dir / "similarity.sql")


if __name__ == "__main__":
    run_task(
        task_name    = TASK_NAME,
        setup_fn     = setup,
        valid_modes  = ["vanilla", "duckloop"],
        result_files = ["best_pair.csv"],
        description  = __doc__,
    )
