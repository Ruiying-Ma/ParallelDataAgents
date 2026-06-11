#!/usr/bin/env python3
"""
Project setup for fd (functional dependency discovery).

Creates a project folder containing:
    db.duckdb        — copy of tpcds/databases/base_sf{sf}.duckdb, with a
                       synthetic ss_visit_segment column injected into
                       store_sales. The column is functionally determined by
                       five semantically meaningful, cross-table attributes:
                         date_dim.d_day_name, time_dim.t_shift,
                         customer_demographics.cd_credit_rating,
                         household_demographics.hd_buy_potential, item.i_size
    task.md          — task description (vanilla or duckloop variant), with the
                       target attribute filled in
    target.txt       — the target attribute (read by the vanilla task.md)

When ``--mode duckloop`` is selected, ``runner.run_task`` additionally
assembles a ``duckloop/`` package and ``duckloop_readme.md`` into the
project directory based on the ``--materialize`` / ``--parallel`` /
``--sample`` / ``--trim`` / ``--primitives`` flags. See ``tasks/runner.py``.

The ``--bash-default-timeout-ms`` / ``--bash-max-timeout-ms`` flags are
forwarded by ``runner`` into the project's ``.claude/settings.json``
``env`` — they set the per-command Bash timeout (also the
foreground→background push threshold) and the ceiling on a model-requested
timeout, respectively. Omit either to leave it at Claude Code's default.

The original base_sf{sf}.duckdb is never modified.

Usage:
    python run.py --mode <vanilla|duckloop> --sf <sf> --model <model> --run_id <id>
                  [--materialize temp_table|perm_table]
                  [--parallel batched]
                  [--sample multi_ratio|tunable_ratio|direct_ratio]
                  [--trim topk]
                  [--primitives fd]
                  [--bash-default-timeout-ms MS] [--bash-max-timeout-ms MS]
                  [--interactive]
"""
import argparse
import shutil
import sys
import duckdb
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from runner import REPO_ROOT, run_task

TASK_NAME = "fd"
TASK_DIR  = Path(__file__).parent

# Target attribute the agent must find a functional dependency for.
TARGET_ATTR = "ss_visit_segment"

# FD-specific hint shown only when the trim variant is built (top_k / order_by
# exist). Injected into the duckloop task.md at the {{trim_hint}} placeholder.
_TRIM_HINT = (
    "If you only care about the **zero-violation** candidates (the exact FDs) in "
    "a sweep, don't sweep all and filter — trim: `order_by` violations "
    "**ascending** with a small `top_k` (your guess at how many FDs exist). If "
    "even the top-`k` has none, the whole sweep has no FD — proven without the "
    "full sweep, saving a lot of time."
)


def _trim_enabled() -> bool:
    """Peek at argv for ``--trim topk`` so the task hint can be conditional.
    ``run_task`` does the authoritative parse; this only reads the flag."""
    p = argparse.ArgumentParser(add_help=False)
    p.add_argument("--trim", default=None)
    known, _ = p.parse_known_args()
    return known.trim == "topk"


# ── Synthesis ─────────────────────────────────────────────────────────────────
#
# Inject an ss_visit_segment column into store_sales that is exactly determined
# by five cross-table, semantically meaningful attributes:
#   date_dim.d_day_name, time_dim.t_shift, customer_demographics.cd_credit_rating,
#   household_demographics.hd_buy_potential, item.i_size
#
# Each attribute is encoded as an 8-ary digit (buckets 0–7) and combined into a
# single formula value. NULL-FK rows get a fixed default contribution via
# COALESCE so that every attribute combination maps to exactly one segment
# regardless of LEFT/INNER joins used in the agent's test queries. The sparse
# formula values are then remapped to contiguous 1..N categories via a random
# dense rank so the encoding cannot be reverse-engineered from the magnitudes.

def _inject_visit_segment(db_path: Path) -> None:
    con = duckdb.connect(str(db_path))
    try:
        print("[setup] Injecting ss_visit_segment into store_sales ...")
        con.execute("ALTER TABLE store_sales ADD COLUMN ss_visit_segment INTEGER DEFAULT 0")
        # Step 1: compute formula for ALL rows via LEFT JOINs.
        # COALESCE gives NULL-FK rows a fixed default contribution so that every
        # (d_day_name, t_shift, cd_credit_rating, hd_buy_potential, i_size) group
        # maps to exactly one formula value regardless of LEFT/INNER JOIN in test queries.
        # Formula encodes 5 attributes as 8-ary digits (buckets 0–7):
        #   day_bucket * 8^4 + shift_bucket * 8^3 + credit_bucket * 8^2
        #   + buy_potential_bucket * 8 + size_bucket
        con.execute("""
            CREATE TEMP TABLE _ss_visit_formula AS
            SELECT
                ss.rowid AS _rowid,
                CAST(
                    CASE COALESCE(d.d_day_name, 'Monday')
                        WHEN 'Monday'    THEN 0
                        WHEN 'Tuesday'   THEN 1
                        WHEN 'Wednesday' THEN 2
                        WHEN 'Thursday'  THEN 3
                        WHEN 'Friday'    THEN 4
                        WHEN 'Saturday'  THEN 5
                        WHEN 'Sunday'    THEN 6
                        ELSE 0
                    END * 4096 +
                    CASE COALESCE(t.t_shift, 'first')
                        WHEN 'first'  THEN 0
                        WHEN 'second' THEN 1
                        WHEN 'third'  THEN 2
                        ELSE 0
                    END * 512 +
                    CASE COALESCE(cd.cd_credit_rating, 'Unknown')
                        WHEN 'Good'      THEN 0
                        WHEN 'High Risk' THEN 1
                        WHEN 'Low Risk'  THEN 2
                        WHEN 'Unknown'   THEN 3
                        ELSE 3
                    END * 64 +
                    CASE COALESCE(hd.hd_buy_potential, 'Unknown')
                        WHEN '0-500'      THEN 0
                        WHEN '501-1000'   THEN 1
                        WHEN '1001-5000'  THEN 2
                        WHEN '5001-10000' THEN 3
                        WHEN '>10000'     THEN 4
                        WHEN 'Unknown'    THEN 5
                        ELSE 5
                    END * 8 +
                    CASE COALESCE(i.i_size, 'N/A')
                        WHEN 'N/A'         THEN 0
                        WHEN 'economy'     THEN 1
                        WHEN 'extra large' THEN 2
                        WHEN 'large'       THEN 3
                        WHEN 'medium'      THEN 4
                        WHEN 'petite'      THEN 5
                        WHEN 'small'       THEN 6
                        ELSE 0
                    END
                AS INTEGER) AS formula_val
            FROM store_sales ss
            LEFT JOIN date_dim d              ON ss.ss_sold_date_sk = d.d_date_sk
            LEFT JOIN time_dim t              ON ss.ss_sold_time_sk = t.t_time_sk
            LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk    = cd.cd_demo_sk
            LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk   = hd.hd_demo_sk
            LEFT JOIN item i                  ON ss.ss_item_sk      = i.i_item_sk
        """)
        con.execute("""
            UPDATE store_sales
            SET ss_visit_segment = f.formula_val
            FROM _ss_visit_formula f
            WHERE store_sales.rowid = f._rowid
        """)
        con.execute("DROP TABLE _ss_visit_formula")
        # Step 2: remap sparse formula values to contiguous 1..N via random dense rank.
        con.execute("""
            UPDATE store_sales
            SET ss_visit_segment = mapping.new_level
            FROM (
                SELECT raw_val,
                       ROW_NUMBER() OVER (ORDER BY RANDOM()) AS new_level
                FROM (
                    SELECT DISTINCT ss_visit_segment AS raw_val
                    FROM store_sales
                ) t
            ) mapping
            WHERE store_sales.ss_visit_segment = mapping.raw_val
        """)
        count = con.execute(
            "SELECT COUNT(DISTINCT ss_visit_segment) FROM store_sales"
        ).fetchone()[0]
        print(f"  Done ({count} distinct ss_visit_segment categories).")
    finally:
        con.close()


# ── Task setup ────────────────────────────────────────────────────────────────

def setup(project_dir: Path, mode: str, sf: str, vanilla_prompt: str) -> None:
    # ── database ───────────────────────────────────────────────────────────────
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not db_src.exists():
        raise FileNotFoundError(f"Database not found: {db_src}")

    db_dst = project_dir / "db.duckdb"
    print(f"[setup] Copying {db_src.name} → db.duckdb ...")
    shutil.copy2(db_src, db_dst)          # copy; original stays untouched
    _inject_visit_segment(db_dst)         # inject synthetic FD signal into the copy

    # ── target attribute ─────────────────────────────────────────────────────
    # The vanilla task.md reads the target from target.txt; the duckloop task.md
    # uses a {{target}} placeholder. Provide both so either variant works.
    (project_dir / "target.txt").write_text(TARGET_ATTR + "\n")

    # ── task description ───────────────────────────────────────────────────────
    if mode == "vanilla":
        task_src = TASK_DIR / f"task_vanilla_{vanilla_prompt}.md"
        if not task_src.exists():
            raise FileNotFoundError(f"Task file not found: {task_src}")
        shutil.copy2(task_src, project_dir / "task.md")
    else:
        task_src = TASK_DIR / "task.md"   # duckloop version (with {{target}})
        if not task_src.exists():
            raise FileNotFoundError(f"Task file not found: {task_src}")
        text = task_src.read_text().replace("{{target}}", TARGET_ATTR)
        # The trimming hint only applies when the trim variant is built; drop
        # the placeholder (and its blank line) otherwise.
        trim_block = (_TRIM_HINT + "\n\n") if _trim_enabled() else ""
        text = text.replace("{{trim_hint}}\n", trim_block)
        (project_dir / "task.md").write_text(text)


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    run_task(
        task_name    = TASK_NAME,
        setup_fn     = setup,
        valid_modes  = ["vanilla", "duckloop"],
        result_files = ["fd_discovery.py", "fd_determinant.sql"],
        description  = __doc__,
    )
