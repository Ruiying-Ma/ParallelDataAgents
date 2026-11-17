#!/usr/bin/env python3
"""
Project setup for sale_contribution_exceptions.

Creates a project folder containing:
    db.duckdb   — copy of tpcds/databases/base_sf{sf}.duckdb with a synthetic
                  sale_contribution_value column injected into store_sales
    task.md     — task description

Synthetic column injection
--------------------------
Normal formula (all rows):
    sale_contribution_value =
        ROUND(SQRT(
            (ss_ext_list_price  - ss_ext_wholesale_cost)
            * (ss_ext_sales_price - ss_ext_discount_amt)
        ), 2)

    Semantic: geometric mean of (a) the list-price profit margin and (b) the net
    revenue received after coupon discounts.  Analogous to the Fisher Ideal Index —
    it balances the optimistic (list price) and realised (net revenue) views of the
    transaction's contribution.  Both factors are always >= 0 in the dataset, so
    SQRT is always defined for non-NULL rows.  ~8.4 % of rows have NULL in at
    least one input column and produce NULL output.

Exceptions (~4 % of rows):
    Transactions where the household is in the highest income bracket
    (hd_income_band_sk = 20, $190 001–$200 000) AND ss_ext_tax > 0 have
    ss_ext_tax added to sale_contribution_value, simulating a calculation
    error where the tax paid by premium customers was mistakenly counted
    as additional store revenue.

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
from runner import REPO_ROOT, run_task

TASK_NAME = "sale_contribution_exceptions"
TASK_DIR  = Path(__file__).parent


def _inject_sale_contribution(db_path: Path) -> None:
    import duckdb
    con = duckdb.connect(str(db_path))
    try:
        con.execute(
            "ALTER TABLE store_sales ADD COLUMN sale_contribution_value DECIMAL(10,2)"
        )
        con.execute("""
            UPDATE store_sales
            SET sale_contribution_value = ROUND(
                SQRT(
                    (ss_ext_list_price  - ss_ext_wholesale_cost)
                    * (ss_ext_sales_price - ss_ext_discount_amt)
                ),
                2
            )
        """)
        # Anomaly: highest income bracket + taxable transaction
        con.execute("""
            UPDATE store_sales
            SET sale_contribution_value = ROUND(sale_contribution_value + ss_ext_tax, 2)
            WHERE ss_hdemo_sk IN (
                SELECT hd_demo_sk FROM household_demographics WHERE hd_income_band_sk = 20
            )
            AND ss_ext_tax > 0
        """)
        n_anomaly = con.execute("""
            SELECT COUNT(*) FROM store_sales
            WHERE ss_hdemo_sk IN (
                SELECT hd_demo_sk FROM household_demographics WHERE hd_income_band_sk = 20
            )
            AND ss_ext_tax > 0
        """).fetchone()[0]
        n_total = con.execute("SELECT COUNT(*) FROM store_sales").fetchone()[0]
        print(
            f"[inject] sale_contribution_value added — "
            f"exception rows: {n_anomaly:,} / {n_total:,} ({100 * n_anomaly / n_total:.1f} %)"
        )
    finally:
        con.close()


def setup(project_dir: Path, mode: str, sf: str, vanilla_prompt: str) -> None:
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not db_src.exists():
        raise FileNotFoundError(f"Database not found: {db_src}")
    db_dst = project_dir / "db.duckdb"
    shutil.copy2(db_src, db_dst)
    print(f"[db] copied {db_src.name} -> {db_dst}")

    _inject_sale_contribution(db_dst)

    task_src = TASK_DIR / (f"task_vanilla_{vanilla_prompt}.md" if mode == "vanilla" else "task.md")
    if not task_src.exists():
        raise FileNotFoundError(f"Task file not found: {task_src}")
    shutil.copy2(task_src, project_dir / "task.md")


if __name__ == "__main__":
    run_task(
        task_name    = TASK_NAME,
        setup_fn     = setup,
        valid_modes  = ["vanilla", "duckloop"],
        result_files = ["exceptions.sql"],
        description  = __doc__,
    )
