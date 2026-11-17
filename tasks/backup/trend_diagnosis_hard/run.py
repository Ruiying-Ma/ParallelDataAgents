#!/usr/bin/env python3
"""
Project setup for trend_diagnosis (anomalous-trend root-cause diagnosis).

Creates a project folder containing:
    db.duckdb        — copy of tpcds/databases/base_sf{sf}.duckdb, with a
                       synthetic anomaly injected into store_sales. In 2002 a
                       dirty-ERP-feed sub-cohort of the Q64 cross-channel
                       bundle has its ss_wholesale_cost inflated (× 2.6). The
                       sub-cohort is defined by a CONJUNCTION of two predicates
                       on the sale-time vs current household profile:
                         current income band lower than at sale, AND
                         more dependents now than at sale.
                       Neither predicate alone isolates the spike. The
                       injection logic lives in trend_diagnosis/modify_db.sql.
    trend.sql        — the trend query whose 2002 spike the agent must explain
                       (copied verbatim from trend_diagnosis/trend.sql)
    task.md          — task description (vanilla or duckloop variant)

When ``--mode duckloop`` is selected, ``runner.run_task`` additionally
assembles a ``duckloop/`` package and ``duckloop_readme.md`` into the
project directory based on the ``--materialize`` / ``--parallel`` /
``--sample`` flags. See ``tasks/runner.py``.

The ``--bash-default-timeout-ms`` / ``--bash-max-timeout-ms`` flags are
forwarded by ``runner`` into the project's ``.claude/settings.json``
``env`` — they set the per-command Bash timeout (also the
foreground→background push threshold) and the ceiling on a model-requested
timeout, respectively. Omit either to leave it at Claude Code's default.

The original base_sf{sf}.duckdb is never modified.

The synthetic-data assets (modify_db.sql, trend.sql, and the reference
answer trend_subgroup.sql / reveal.sql) live alongside this script in
``tasks/trend_diagnosis/``.

Usage:
    python run.py --mode <vanilla|duckloop> --sf <sf> --model <model> --run_id <id>
                  [--materialize temp_table|perm_table]
                  [--parallel batched]
                  [--sample multi_ratio|tunable_ratio|direct_ratio]
                  [--bash-default-timeout-ms MS] [--bash-max-timeout-ms MS]
                  [--interactive]
"""
import shutil
import sys
import duckdb
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from runner import REPO_ROOT, run_task

TASK_NAME = "trend_diagnosis_hard"
TASK_DIR  = Path(__file__).parent

# Synthetic-data assets live alongside this script.
ASSETS_DIR = TASK_DIR


# ── Synthesis ─────────────────────────────────────────────────────────────────
#
# Apply trend_diagnosis/modify_db.sql to the copied database. The script wraps
# its work in a single transaction and uses TEMP tables, so the entire file can
# be handed to one duckdb ``execute`` call. It inflates ss_wholesale_cost (and
# recomputes ss_ext_wholesale_cost / ss_net_profit to keep the TPC-DS accounting
# invariants) for the hidden 2002 sub-cohort, which is what trend.sql surfaces
# as a 2002 avg-wholesale-price spike.

def _inject_trend_spike(db_path: Path) -> None:
    modify_sql = (ASSETS_DIR / "modify_db.sql").read_text()
    con = duckdb.connect(str(db_path))
    try:
        print("[setup] Injecting trend spike via modify_db.sql ...")
        con.execute(modify_sql)
        print("  Done (modify_db.sql applied).")
    finally:
        con.close()


# ── Task setup ────────────────────────────────────────────────────────────────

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
    # Reuse a cached full DB (base + deterministic spike injection) if one exists
    # for this (task, sf) — skips the ~27 GB copy + injection. Falls back to
    # building it (and populating the cache) if anything is missing/unavailable.
    _reused = False
    try:
        import sys as _sys
        _sys.path.insert(0, str(REPO_ROOT / "tasks"))
        import _db_cache
        # The wrap/wrap_pool variants run as --mode vanilla but open db.duckdb
        # READ-ONLY (the agent works off the sample), so they can hardlink the
        # read-only cache instantly. Only PLAIN vanilla opens db.duckdb
        # read-WRITE and needs a real writable copy.
        _is_wrap = bool(duckloop_cfg and duckloop_cfg.get("variant"))
        _reused = _db_cache.place_full_db(
            "trend_diagnosis_hard", sf, db_dst, writable=(mode == "vanilla" and not _is_wrap))
        if _reused:
            print(f"[setup] reused cached full db.duckdb ({_db_cache.full_db_path('trend_diagnosis_hard', sf)})")
    except Exception as _e:
        print(f"[setup] full-DB cache unavailable ({_e}); building fresh")
        _reused = False
    if not _reused:
        print(f"[setup] Copying {db_src.name} → db.duckdb ...")
        shutil.copy2(db_src, db_dst)          # copy; original stays untouched
        _inject_trend_spike(db_dst)           # inject synthetic anomaly into the copy
        try:
            import _db_cache  # already on path if the import above worked
            _db_cache.save_full_db("trend_diagnosis_hard", sf, db_dst)
            print("[setup] cached full db.duckdb for future reuse")
        except Exception as _e:
            print(f"[setup] could not cache full db.duckdb ({_e})")

    # ── trend query the agent must explain ───────────────────────────────────
    trend_src = ASSETS_DIR / "trend.sql"
    if not trend_src.exists():
        raise FileNotFoundError(f"Trend query not found: {trend_src}")
    shutil.copy2(trend_src, project_dir / "trend.sql")

    # ── metric definition the agent's answer is scored by ────────────────────
    metric_src = ASSETS_DIR / "metric.sql"
    if not metric_src.exists():
        raise FileNotFoundError(f"Metric definition not found: {metric_src}")
    shutil.copy2(metric_src, project_dir / "metric.sql")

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


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    run_task(
        task_name    = TASK_NAME,
        setup_fn     = setup,
        valid_modes  = ["vanilla", "duckloop"],
        result_files = ["trend_discovery.py", "trend_subgroup.sql"],
        description  = __doc__,
    )
