#!/usr/bin/env python3
"""
Project setup for habitual_returner_discovery_v2_v1.

Identical to habitual_returner_discovery_v2 (same template, scoring, sampler
family) except the ground truth: a 3-event chain store return -> web purchase
(same customer, within 10 days) -> web return of that order, instead of v2's
4-event chain (see habitual_returner_label.sql). The prompts state the 10-day
window explicitly.

Creates a project folder containing:
    db.duckdb           — copy of tpcds/databases/base_sf{sf}.duckdb, with a
                          habitual_returner_labels table injected from the
                          ground-truth labelling query
    task.md             — task description (vanilla or duckloop variant)
    pattern_template.sql — template the agent builds its answer from; also shows
                          how coverage and purity are scored against the
                          ground-truth labels

When ``--mode duckloop`` is selected, ``runner.run_task`` additionally
assembles a ``duckloop/`` package and ``duckloop_readme.md`` into the
project directory based on the ``--materialize`` / ``--parallel`` /
``--sample`` / ``--trim`` flags. See ``tasks/runner.py``.

The original base_sf{sf}.duckdb is never modified.

Usage:
    python run.py --mode <vanilla|duckloop> --sf <sf> --model <model> --run_id <id>
                  [--materialize temp_table|perm_table]
                  [--parallel batched] [--sample multi_ratio]
                  [--trim topk]
                  [--interactive]
"""
import shutil
import sys
import duckdb
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from runner import REPO_ROOT, PROJECTS_DIR, run_task

TASK_NAME  = "habitual_returner_discovery_v2_v1"
TASK_DIR   = Path(__file__).parent

LABEL_SQL = TASK_DIR / "habitual_returner_label.sql"
PATTERN_TEMPLATE_SQL = TASK_DIR / "pattern_template.sql"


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


# duckloop task prompts, keyed by the (materialize, parallel, sample, trim) axis
# selection. Only combinations wired below have a calibrated prompt; any other
# combination is unsupported until its task_duckloop_*.md is written and
# registered here.
_DUCKLOOP_PROMPTS: dict = {
}


def _resolve_duckloop_prompt(duckloop_cfg: dict | None) -> str:
    """Pick the duckloop task.md from the chosen axes; raise if unsupported."""
    cfg = duckloop_cfg or {}
    key = (cfg.get("materialize"), cfg.get("parallel"), cfg.get("sample"), cfg.get("trim"))
    md = _DUCKLOOP_PROMPTS.get(key)
    if md is None:
        supported = ", ".join(str(k) for k in _DUCKLOOP_PROMPTS) or "(none)"
        raise ValueError(
            f"duckloop prompt unsupported for (materialize, parallel, sample, trim)={key}. "
            f"Supported: {supported}. Add a task_duckloop_*.md and register it in _DUCKLOOP_PROMPTS."
        )
    return md


def setup(project_dir: Path, mode: str, sf: str, vanilla_prompt: str,
          time_limit: str | None = None, duckloop_cfg: dict | None = None) -> None:
    # ── database ───────────────────────────────────────────────────────────────
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not db_src.exists():
        raise FileNotFoundError(f"Database not found: {db_src}")

    db_dst = project_dir / "db.duckdb"
    # Reuse a cached full DB (base + labels) if one exists for this (task, sf) —
    # skips the 27 GB copy + label injection. Falls back to building + caching it.
    _reused = False
    try:
        import sys as _sys
        _sys.path.insert(0, str(REPO_ROOT / "tasks"))
        import _db_cache
        # The wrap variant runs as --mode vanilla but opens db.duckdb READ-ONLY
        # (the agent works off the sample), so it can hardlink the read-only
        # cache instantly. Only PLAIN vanilla opens db.duckdb read-WRITE and
        # needs a real writable copy.
        _is_wrap = bool(duckloop_cfg and duckloop_cfg.get("variant"))
        _reused = _db_cache.place_full_db(
            TASK_NAME, sf, db_dst,
            writable=(mode == "vanilla" and not _is_wrap))
        if _reused:
            print(f"[setup] reused cached full db.duckdb "
                  f"({_db_cache.full_db_path(TASK_NAME, sf)})")
    except Exception as _e:
        print(f"[setup] full-DB cache unavailable ({_e}); building fresh")
        _reused = False
    if not _reused:
        shutil.copy2(db_src, db_dst)      # copy; original stays untouched
        _inject_labels(db_dst)            # add labels to the copy only
        try:
            import _db_cache
            _db_cache.save_full_db(TASK_NAME, sf, db_dst)
            print("[setup] cached full db.duckdb for future reuse")
        except Exception as _e:
            print(f"[setup] could not cache full db.duckdb ({_e})")

    # ── task description ───────────────────────────────────────────────────────
    if mode == "vanilla":
        task_src = TASK_DIR / f"task_vanilla_{vanilla_prompt}.md"
    else:
        # duckloop: the prompt is chosen by the materialize / parallel / sample
        # / trim axes.
        task_src = TASK_DIR / _resolve_duckloop_prompt(duckloop_cfg)

    if not task_src.exists():
        raise FileNotFoundError(f"Task file not found: {task_src}")
    text = task_src.read_text()
    # cmpr_budg ships a hard wall-clock budget: fill the {{time_limit}}
    # placeholder with the value resolved by runner from (task, sf, agent).
    if vanilla_prompt == "cmpr_budg":
        if not time_limit:
            raise ValueError("cmpr_budg requires a time_limit to fill in {{time_limit}}")
        text = text.replace("{{time_limit}}", time_limit)
    (project_dir / "task.md").write_text(text)

    # Copy the pattern SQL template (referenced by task.md as the artifact the
    # agent builds its answer from; also defines coverage & purity scoring).
    if not PATTERN_TEMPLATE_SQL.exists():
        raise FileNotFoundError(f"Pattern template not found: {PATTERN_TEMPLATE_SQL}")
    shutil.copy2(PATTERN_TEMPLATE_SQL, project_dir / "pattern_template.sql")


if __name__ == "__main__":
    run_task(
        task_name    = TASK_NAME,
        setup_fn     = setup,
        valid_modes  = ["vanilla", "duckloop"],
        result_files = ["pattern.sql", "pattern_search.py"],
        description  = __doc__,
    )
