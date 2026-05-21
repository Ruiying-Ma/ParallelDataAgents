#!/usr/bin/env python3
"""
Project setup for habitual_returner_discovery.

Creates a project folder containing:
    db.duckdb        — copy of tpcds/databases/base_sf{sf}.duckdb, with a
                       habitual_returner_labels table injected from the
                       ground-truth labelling query
    task.md          — task description (vanilla or duckloop variant)
    duckloop.py      — duckloop helper (duckloop mode only)
    duckloop_readme.md — duckloop usage guide (duckloop mode only)

The original base_sf{sf}.duckdb is never modified.

Usage:
    python run.py --mode <vanilla|duckloop> --sf <sf> --model <model> --run_id <id>
                  [--interactive]
"""
import shutil
import sys
import duckdb
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from runner import REPO_ROOT, PROJECTS_DIR, run_task

TASK_NAME  = "habitual_returner_discovery"
TASK_DIR   = Path(__file__).parent
DUCKLOOP_DIR = TASK_DIR / "duckloop"

LABEL_SQL = TASK_DIR / "habitual_returner_label.sql"


def _inject_labels(db_path: Path) -> None:
    """
    Materialise the habitual_returner_labels table into db_path.

    Reads the labelling query from habitual_returner_label.sql and executes:
        CREATE TABLE habitual_returner_labels AS (<query>)

    The table has two columns:
        customer_sk         INTEGER
        habitual_returner   INTEGER  (1 = habitual returner, 0 = not)
    """
    label_query = LABEL_SQL.read_text()
    con = duckdb.connect(str(db_path))
    try:
        con.execute(
            f"CREATE TABLE habitual_returner_labels AS ({label_query})"
        )
        n = con.execute(
            "SELECT COUNT(*), SUM(habitual_returner) FROM habitual_returner_labels"
        ).fetchone()
        print(f"[setup] habitual_returner_labels: {n[0]:,} rows, {n[1]:,} positives "
              f"({100 * n[1] / n[0]:.1f}%)")
    finally:
        con.close()


def setup(project_dir: Path, mode: str, sf: str) -> None:
    # ── database ───────────────────────────────────────────────────────────────
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not db_src.exists():
        raise FileNotFoundError(f"Database not found: {db_src}")

    db_dst = project_dir / "db.duckdb"
    shutil.copy2(db_src, db_dst)          # copy; original stays untouched
    _inject_labels(db_dst)                # add labels to the copy only

    # ── task description ───────────────────────────────────────────────────────
    if mode == "vanilla":
        task_src = TASK_DIR / "task_vanilla.md"
    else:
        task_src = TASK_DIR / "task.md"   # duckloop version (to be added later)

    if not task_src.exists():
        raise FileNotFoundError(f"Task file not found: {task_src}")
    shutil.copy2(task_src, project_dir / "task.md")

    # ── duckloop assets (duckloop mode only) ───────────────────────────────────
    if mode == "duckloop":
        dl_py  = DUCKLOOP_DIR / "duckloop.py"
        dl_readme = DUCKLOOP_DIR / "README.md"
        if not dl_py.exists():
            raise FileNotFoundError(f"duckloop.py not found: {dl_py}")
        shutil.copy2(dl_py,     project_dir / "duckloop.py")
        shutil.copy2(dl_readme, project_dir / "duckloop_readme.md")


if __name__ == "__main__":
    run_task(
        task_name    = TASK_NAME,
        setup_fn     = setup,
        valid_modes  = ["vanilla", "duckloop"],
        result_files = ["best_pattern.sql"],
        description  = __doc__,
    )
