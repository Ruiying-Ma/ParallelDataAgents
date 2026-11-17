"""Experiment: can a persistent CREATE TABLE AS be sped up toward temp-table speed?

Tests several knobs on the timed CREATE TABLE AS step (same JOIN as
test_table_vs_temp.py):
  - temp                : reference (in-memory temp catalog)
  - table_default       : plain CREATE TABLE main.X (baseline)
  - table_no_autockpt   : checkpoint_threshold bumped huge (disable auto-checkpoint
                          during the statement) -- the user's hypothesis
  - table_no_order      : preserve_insertion_order=false
  - table_combo         : both of the above

Only the CREATE ... AS statement is timed. DROP (+ CHECKPOINT for table cases)
runs outside the timer.

Usage: python exp_table_speedup.py [sf1|sf10]   (default sf1)
"""
from __future__ import annotations

import os
import statistics
import sys
import time

import duckdb

SF = sys.argv[1] if len(sys.argv) > 1 else "sf1"
BASE_DB = f"/home/ruiying021120/ParallelAgents/tpcds/databases/base_{SF}.duckdb"
WORK_DB = "/home/ruiying021120/ParallelAgents/cte_mat_test/work.duckdb"

JOIN_SQL = """SELECT c.cd_gender, c.cd_marital_status, c.cd_education_status,
       c.cd_purchase_estimate,
       c.cd_credit_rating, c.cd_dep_count, c.cd_dep_employed_count,
       c.cd_dep_college_count,
       h.hd_buy_potential, h.hd_dep_count, h.hd_vehicle_count,
       ib.ib_lower_bound, ib.ib_upper_bound,
       p.p_cost, p.p_response_target, p.p_channel_dmail, p.p_channel_email,
       p.p_channel_catalog, p.p_channel_tv, p.p_channel_radio, p.p_channel_press,
       p.p_channel_event, p.p_channel_demo, p.p_purpose, p.p_discount_active,
       t.t_hour, t.t_am_pm, t.t_shift, t.t_meal_time,
       d.d_year, d.d_dow, d.d_moy, d.d_qoy, d.d_holiday, d.d_weekend,
       d.d_day_name,
       cu.c_preferred_cust_flag, cu.c_birth_year,
       s.ss_quantity
FROM base.store_sales s
LEFT JOIN base.customer_demographics c ON s.ss_cdemo_sk = c.cd_demo_sk
LEFT JOIN base.household_demographics h ON s.ss_hdemo_sk = h.hd_demo_sk
LEFT JOIN base.income_band ib ON h.hd_income_band_sk = ib.ib_income_band_sk
LEFT JOIN base.promotion p ON s.ss_promo_sk = p.p_promo_sk
LEFT JOIN base.time_dim t ON s.ss_sold_time_sk = t.t_time_sk
LEFT JOIN base.date_dim d ON s.ss_sold_date_sk = d.d_date_sk
LEFT JOIN base.customer cu ON s.ss_customer_sk = cu.c_customer_sk"""


def run_temp(con) -> float:
    con.execute("DROP TABLE IF EXISTS joined_mat_tmp")
    t0 = time.perf_counter()
    con.execute(f"CREATE TEMP TABLE joined_mat_tmp AS ({JOIN_SQL})")
    el = time.perf_counter() - t0
    con.execute("DROP TABLE joined_mat_tmp")
    return el


def run_table(con) -> float:
    con.execute("DROP TABLE IF EXISTS main.joined_mat")
    t0 = time.perf_counter()
    con.execute(f"CREATE TABLE main.joined_mat AS ({JOIN_SQL})")
    el = time.perf_counter() - t0
    con.execute("DROP TABLE main.joined_mat")
    con.execute("CHECKPOINT")
    return el


def time_setting(con, label, fn, setup="", teardown="", n_timed=2):
    if setup:
        con.execute(setup)
    print(f"[{label}] warmup...", flush=True)
    fn(con)
    times = []
    for k in range(n_timed):
        t = fn(con)
        times.append(t)
        print(f"[{label}] run {k + 1}: {t:8.3f}s", flush=True)
    if teardown:
        con.execute(teardown)
    return times


def main() -> None:
    for f in (WORK_DB, WORK_DB + ".wal"):
        if os.path.exists(f):
            os.remove(f)

    print(f"Base DB: {BASE_DB}")
    con = duckdb.connect(WORK_DB)
    results = {}
    try:
        con.execute(f"ATTACH '{BASE_DB}' AS base (READ_ONLY)")

        results["temp"] = time_setting(con, "temp          ", run_temp)
        results["table_default"] = time_setting(con, "table_default ", run_table)

        results["table_no_autockpt"] = time_setting(
            con, "table_no_ckpt ", run_table,
            setup="SET checkpoint_threshold='1TB'",
            teardown="SET checkpoint_threshold='16MB'",
        )
        results["table_no_order"] = time_setting(
            con, "table_no_order", run_table,
            setup="SET preserve_insertion_order=false",
            teardown="SET preserve_insertion_order=true",
        )
        results["table_combo"] = time_setting(
            con, "table_combo   ", run_table,
            setup="SET checkpoint_threshold='1TB'; SET preserve_insertion_order=false",
            teardown="SET checkpoint_threshold='16MB'; SET preserve_insertion_order=true",
        )
    finally:
        con.close()

    print("\n" + "=" * 62)
    print(f"{'setting':<20}{'median':>10}{'min':>10}{'max':>10}    runs")
    print("-" * 62)
    base = statistics.median(results["temp"])
    for label, ts in results.items():
        med = statistics.median(ts)
        runs = ", ".join(f"{t:.2f}" for t in ts)
        print(f"{label:<20}{med:>10.3f}{min(ts):>10.3f}{max(ts):>10.3f}    [{runs}]  ({med/base:.2f}x temp)")


if __name__ == "__main__":
    main()
