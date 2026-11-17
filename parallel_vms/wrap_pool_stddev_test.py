#!/usr/bin/env python3
"""Prepare a REAL wrap_pool fd_hard sf100 layout via runner.setup_duckloop_variant
(placing the cached samples + staging the 4 replicate samples + setting
DUCKLOOP_SAMPLE_DB_REPLICAS via duckloop_agent_env), then run the user's two
agent scripts under the wrapper and print their output verbatim.

Runs ON the worker that holds fd_hard's cache (full DB + small/large samples +
samples_var reps). Never touches the cache except via the harness's own
place_sample / place_replicas (read-only copies).
"""
import importlib.util
import os
import shutil
import subprocess
import sys
from pathlib import Path

REPO = Path("/home/ruiying021120/ParallelAgents")
sys.path.insert(0, str(REPO / "tasks"))
sys.path.insert(0, str(REPO))

import _db_cache  # noqa: E402

spec = importlib.util.spec_from_file_location("runner", REPO / "tasks" / "runner.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)

SWEEP = r'''import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=4)

candidates = [
    "ss.ss_quantity", "ss.ss_wholesale_cost", "ss.ss_list_price", "ss.ss_sales_price",
    "ss.ss_ext_discount_amt", "ss.ss_ext_sales_price", "ss.ss_ext_wholesale_cost",
    "ss.ss_ext_list_price", "ss.ss_ext_tax", "ss.ss_coupon_amt", "ss.ss_net_paid",
    "ss.ss_net_paid_inc_tax", "ss.ss_net_profit",
    "d.d_date", "d.d_month_seq", "d.d_week_seq", "d.d_quarter_seq", "d.d_year",
    "d.d_dow", "d.d_moy", "d.d_dom", "d.d_qoy", "d.d_fy_year", "d.d_fy_quarter_seq",
    "d.d_fy_week_seq", "d.d_day_name", "d.d_quarter_name", "d.d_holiday", "d.d_weekend",
    "d.d_following_holiday", "d.d_current_day", "d.d_current_week", "d.d_current_month",
    "d.d_current_quarter", "d.d_current_year",
    "t.t_time", "t.t_hour", "t.t_minute", "t.t_second", "t.t_am_pm", "t.t_shift",
    "t.t_sub_shift", "t.t_meal_time",
    "i.i_current_price", "i.i_wholesale_cost", "i.i_brand", "i.i_class", "i.i_category",
    "i.i_manufact", "i.i_size", "i.i_formulation", "i.i_color", "i.i_units",
    "i.i_container", "i.i_manager_id",
    "c.c_salutation", "c.c_preferred_cust_flag", "c.c_birth_day", "c.c_birth_month",
    "c.c_birth_year", "c.c_birth_country",
    "cd.cd_gender", "cd.cd_marital_status", "cd.cd_education_status",
    "cd.cd_purchase_estimate", "cd.cd_credit_rating", "cd.cd_dep_count",
    "cd.cd_dep_employed_count", "cd.cd_dep_college_count",
    "hd.hd_buy_potential", "hd.hd_dep_count", "hd.hd_vehicle_count",
    "ca.ca_city", "ca.ca_county", "ca.ca_state", "ca.ca_zip", "ca.ca_country",
    "ca.ca_gmt_offset", "ca.ca_location_type",
    "s.s_rec_start_date", "s.s_rec_end_date", "s.s_store_name", "s.s_number_employees",
    "s.s_floor_space", "s.s_hours", "s.s_manager", "s.s_geography_class",
    "s.s_market_desc", "s.s_market_manager", "s.s_division_name", "s.s_company_name",
    "s.s_city", "s.s_county", "s.s_state", "s.s_zip", "s.s_country", "s.s_gmt_offset",
    "s.s_tax_percentage",
    "p.p_cost", "p.p_response_target", "p.p_promo_name", "p.p_channel_dmail",
    "p.p_channel_email", "p.p_channel_catalog", "p.p_channel_tv", "p.p_channel_radio",
    "p.p_channel_press", "p.p_channel_event", "p.p_channel_demo", "p.p_channel_details",
    "p.p_purpose", "p.p_discount_active",
]

# The prefix materializes `base` with FLATTENED column names (ss_quantity, d_dow,
# i_size, ...), so each per-query GROUP BY must reference base's bare column name,
# not the source-table alias. Strip the "alias." prefix from every candidate.
candidates = [c.split(".", 1)[1] for c in candidates]

prefix = """
WITH base AS MATERIALIZED (
    SELECT ss.ss_visit_segment,
           ss.ss_quantity, ss.ss_wholesale_cost, ss.ss_list_price, ss.ss_sales_price,
           ss.ss_ext_discount_amt, ss.ss_ext_sales_price, ss.ss_ext_wholesale_cost,
           ss.ss_ext_list_price, ss.ss_ext_tax, ss.ss_coupon_amt, ss.ss_net_paid,
           ss.ss_net_paid_inc_tax, ss.ss_net_profit,
           d.*, t.*, i.*, c.*, cd.*, hd.*, ca.*, s.*, p.*
    FROM store_sales ss
    LEFT JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
    LEFT JOIN time_dim t ON ss.ss_sold_time_sk = t.t_time_sk
    LEFT JOIN item i ON ss.ss_item_sk = i.i_item_sk
    LEFT JOIN customer c ON ss.ss_customer_sk = c.c_customer_sk
    LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk = cd.cd_demo_sk
    LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk = hd.hd_demo_sk
    LEFT JOIN customer_address ca ON ss.ss_addr_sk = ca.ca_address_sk
    LEFT JOIN store s ON ss.ss_store_sk = s.s_store_sk
    LEFT JOIN promotion p ON ss.ss_promo_sk = p.p_promo_sk
)
"""

con.loop(
    """
    SELECT '{candidate}' AS determinant_attrs,
           COUNT(*) FILTER (WHERE target_count > 1) AS violating_groups,
           COALESCE(MAX(target_count), 0) AS max_targets_per_group,
           COUNT(*) FILTER (WHERE row_count > 1) AS repeated_groups,
           COALESCE(SUM(row_count) FILTER (WHERE row_count > 1), 0) AS rows_in_repeated_groups,
           COUNT(*) AS determinant_groups
    FROM (
        SELECT {candidate} AS determinant_value,
               COUNT(DISTINCT ss_visit_segment) AS target_count,
               COUNT(*) AS row_count
        FROM base
        GROUP BY {candidate}
    ) grouped
    """,
    prefix=prefix,
    candidate=candidates,
    top_k=0.15,
    order_by=[("violating_groups", "asc"), ("rows_in_repeated_groups", "desc")],
)
'''

FD_SQL = r'''-- Minimal meaningful determinant for ss_visit_segment:
--   sale day of week + item size + customer birth country
--
-- Business interpretation: visit segments are assigned from the intersection
-- of weekly shopping timing, product-size preference, and customer origin.
SELECT
    'd.d_dow, i.i_size, c.c_birth_country' AS determinant_attrs,
    COUNT(*)                               AS violating_groups
FROM (
    SELECT
        d.d_dow,
        i.i_size,
        c.c_birth_country
    FROM store_sales AS ss
    LEFT JOIN date_dim AS d
        ON ss.ss_sold_date_sk = d.d_date_sk
    LEFT JOIN item AS i
        ON ss.ss_item_sk = i.i_item_sk
    LEFT JOIN customer AS c
        ON ss.ss_customer_sk = c.c_customer_sk
    GROUP BY
        d.d_dow,
        i.i_size,
        c.c_birth_country
    HAVING COUNT(DISTINCT ss.ss_visit_segment) > 1
) AS violations;
'''

CHECK = r'''import duckdb
from pathlib import Path

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=4)
con.execute(Path("fd_determinant.sql").read_text()).df()
'''


def main():
    folder = Path.home() / "wrap_pool_test" / "fd_hard"
    work = folder / "work"
    if folder.exists():
        shutil.rmtree(folder)
    work.mkdir(parents=True)

    full = _db_cache.full_db_path("fd_hard", "100")
    if not full.is_file():
        sys.exit(f"[abort] fd_hard full DB not cached: {full}")
    # hardlink the read-only cache full DB (instant; only ever read here)
    try:
        os.link(str(full), str(work / "db.duckdb"))
    except OSError:
        shutil.copy2(str(full), str(work / "db.duckdb"))
    (work / "task.md").write_text("# fd_hard wrap_pool stddev test\n")

    print("========== setup_duckloop_variant ==========", flush=True)
    runner.setup_duckloop_variant(
        folder, "wrap_pool", sample_ratio=0.001, min_rows=1000, max_rows=50000, sf="100")

    env = {**os.environ, **runner.duckloop_agent_env(folder, "wrap_pool")}
    print("\n========== agent env (duckloop-related) ==========", flush=True)
    for k in sorted(env):
        if k.startswith("DUCKLOOP") or k == "PYTHONPATH":
            print(f"{k}={env[k]}", flush=True)
    sd = work / ".sample"
    print("\n.sample/ contents:", flush=True)
    for p in sorted(sd.glob("*.duckdb")):
        print(f"  {p.stat().st_size/1e6:8.1f} MB  {p.name}", flush=True)

    (work / "sweep_single.py").write_text(SWEEP)
    (work / "fd_determinant.sql").write_text(FD_SQL)
    (work / "check_sql.py").write_text(CHECK)

    print("\n\n########## con.loop TEST (sweep_single.py) ##########", flush=True)
    # 'y' continue the estimation pass, then 'y' escalate to the larger sample
    # (terminal for sf100) -> exercises BOTH the small- and large-sample stddev.
    r1 = subprocess.run([sys.executable, "sweep_single.py"], cwd=work, env=env,
                        input="y\ny\n", capture_output=True, text=True)
    print("----- STDOUT -----\n" + r1.stdout, flush=True)
    if r1.stderr.strip():
        print("----- STDERR -----\n" + r1.stderr[-3000:], flush=True)
    print(f"----- exit={r1.returncode} -----", flush=True)

    print("\n\n########## con.execute TEST (check_sql.py) ##########", flush=True)
    # 'y' escalate small->large (exercises the large-sample stddev), then 'n'
    # decline large->full -> exercises BOTH the small- and large-sample stddev.
    r2 = subprocess.run([sys.executable, "check_sql.py"], cwd=work, env=env,
                        input="y\nn\n", capture_output=True, text=True)
    print("----- STDOUT -----\n" + r2.stdout, flush=True)
    if r2.stderr.strip():
        print("----- STDERR -----\n" + r2.stderr[-3000:], flush=True)
    print(f"----- exit={r2.returncode} -----", flush=True)


if __name__ == "__main__":
    main()
