#!/usr/bin/env python3
"""
Project setup for habitual_returner_discovery.

Creates a project folder containing:
    db.duckdb           — copy of tpcds/databases/base_sf{sf}.duckdb, with a
                          habitual_returner_labels table injected from the
                          ground-truth labelling query
    task.md             — task description (vanilla or duckloop variant)
    coverage_purity.sql — template showing how coverage and purity are scored
                          against the ground-truth labels

When ``--mode duckloop`` is selected, ``runner.run_task`` additionally
assembles a ``duckloop/`` package and ``duckloop_readme.md`` into the
project directory based on the ``--materialize`` / ``--parallel`` /
``--sample`` / ``--trim`` / ``--primitives`` flags. See ``tasks/runner.py``.
The duckloop ``task.md`` carries the variant-conditional hint ``{{trim_hint}}``,
which is filled when ``--trim topk`` is set and dropped otherwise.

The original base_sf{sf}.duckdb is never modified.

Usage:
    python run.py --mode <vanilla|duckloop> --sf <sf> --model <model> --run_id <id>
                  [--materialize temp_table|perm_table]
                  [--parallel batched] [--sample multi_ratio]
                  [--trim topk] [--primitives fd]
                  [--interactive]
"""
import argparse
import shutil
import sys
import duckdb
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from runner import REPO_ROOT, PROJECTS_DIR, run_task

TASK_NAME  = "habitual_returner_discovery"
TASK_DIR   = Path(__file__).parent

LABEL_SQL = TASK_DIR / "habitual_returner_label.sql"
COVERAGE_PURITY_SQL = TASK_DIR / "coverage_purity.sql"

# Task-specific hint shown only when the trim variant is built (top_k /
# order_by exist). Injected into the duckloop task.md at the {{trim_hint}}
# placeholder. Frames trim as a cheap filter: rank candidates by the
# metric(s) that define what you want and keep top_k, instead of sweeping
# every candidate and filtering the results afterward.
_TRIM_HINT = (
    "Use trimming (`order_by` + a small `top_k`) to **filter** a sweep cheaply: "
    "rank candidates by the metric you care about and keep the top few, instead "
    "of running all and filtering afterward — e.g. `order_by coverage DESC` for "
    "full-coverage patterns, or `order_by purity DESC` for full-purity ones. "
    "If none of the top-`k` clears your bar, nothing in the sweep does — proven "
    "without the full sweep, saving a lot of time."
)


def _trim_enabled() -> bool:
    """Peek at argv for ``--trim topk`` so the task hint can be conditional.
    ``run_task`` does the authoritative parse; this only reads the flag."""
    p = argparse.ArgumentParser(add_help=False)
    p.add_argument("--trim", default=None)
    known, _ = p.parse_known_args()
    return known.trim == "topk"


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


def setup(project_dir: Path, mode: str, sf: str, vanilla_prompt: str) -> None:
    # ── database ───────────────────────────────────────────────────────────────
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not db_src.exists():
        raise FileNotFoundError(f"Database not found: {db_src}")

    db_dst = project_dir / "db.duckdb"
    shutil.copy2(db_src, db_dst)          # copy; original stays untouched
    _inject_labels(db_dst)                # add labels to the copy only

    # ── coverage/purity scoring template ─────────────────────────────────────────
    if not COVERAGE_PURITY_SQL.exists():
        raise FileNotFoundError(f"Scoring template not found: {COVERAGE_PURITY_SQL}")
    shutil.copy2(COVERAGE_PURITY_SQL, project_dir / "coverage_purity.sql")

    # ── task description ───────────────────────────────────────────────────────
    if mode == "vanilla":
        task_src = TASK_DIR / f"task_vanilla_{vanilla_prompt}.md"
        if not task_src.exists():
            raise FileNotFoundError(f"Task file not found: {task_src}")
        shutil.copy2(task_src, project_dir / "task.md")
    else:
        task_src = TASK_DIR / "task.md"   # duckloop version (with {{trim_hint}})
        if not task_src.exists():
            raise FileNotFoundError(f"Task file not found: {task_src}")
        text = task_src.read_text()
        # Each hint is dropped (placeholder + its line removed) unless the
        # matching variant is built.
        trim_block = (_TRIM_HINT + "\n\n") if _trim_enabled() else ""
        text = text.replace("{{trim_hint}}\n", trim_block)
        (project_dir / "task.md").write_text(text)


if __name__ == "__main__":
    run_task(
        task_name    = TASK_NAME,
        setup_fn     = setup,
        valid_modes  = ["vanilla", "duckloop"],
        result_files = ["pattern.sql", "pattern_search.py"],
        description  = __doc__,
    )
