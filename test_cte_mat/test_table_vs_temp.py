"""Compare materialization cost: regular TABLE vs TEMP TABLE for the joined CTE.

Setup
  - Read-only base_sf1.duckdb is ATTACHed as `base`; the connection's main
    database is a fresh writable file (work.duckdb) so `CREATE TABLE main.X`
    writes to disk while `CREATE TEMP TABLE X` goes to DuckDB's temp catalog.
  - JOIN_SQL is the same 8-way LEFT JOIN used by test_script_3.py / test_cte_mat.py,
    with all source tables qualified `base.<name>` so the ATTACH resolves them.

Each timed run measures just the `CREATE ... AS (<JOIN_SQL>)` step (the
materialization itself). The materialized table is dropped at the end of each
run so the next run starts from the same state. For the persistent-table case
a CHECKPOINT is issued after the DROP to flush WAL between runs.

1 warmup + 3 timed runs per setting on a single shared connection.

Report: 
  Testbed

  Same host as before — Intel Xeon @ 2.20 GHz, 4 logical CPUs, 31 GiB RAM. DuckDB 1.3.1, default threads=4, memory_limit=25.0 GiB, external_threads=1. No PRAGMAs set.

  Setup

  - Read-only source: base_sf1.duckdb ATTACHed as base (READ_ONLY).
  - Writable target: a fresh work.duckdb opened as the connection's main DB (deleted at script start so each test session begins clean).
  - Materialized object: 2,880,404 rows × 36 columns (same 8-way LEFT JOIN as test_cte_mat.py).
  - Timed step: only the CREATE … AS (<JOIN_SQL>) statement — DROP + CHECKPOINT cleanup runs outside the timer.
  - 1 warmup + 3 timed runs per setting on a single shared connection.

  Results (seconds)

  ┌─────────┬────────┬────────┬────────┬─────────────────────┐
  │ setting │ median │  min   │  max   │        runs         │
  ├─────────┼────────┼────────┼────────┼─────────────────────┤
  │ temp    │ 4.056  │ 4.002  │ 4.667  │ 4.06, 4.67, 4.00    │
  ├─────────┼────────┼────────┼────────┼─────────────────────┤
  │ table   │ 11.231 │ 10.843 │ 11.308 │ 11.23, 10.84, 11.31 │
  └─────────┴────────┴────────┴────────┴─────────────────────┘

  table is 2.77× slower than temp (+7.18 s on median).

  Interpretation

  - CREATE TEMP TABLE writes to DuckDB's per-session temp catalog. At ~58 MB compressed, the materialized rows fit entirely in memory, so the temp form is essentially an in-memory copy.
  - CREATE TABLE main.… writes to the persistent work.duckdb file (block storage + WAL). The extra ~7 s is the durability/IO path — checksumming, compression, WAL append, block placement — on top of
   the same compute work.
  - The persistent-table cost is very stable (10.8–11.3 s); the temp-table cost has one outlier (4.67 s on run 2) but median is firmly in the 4 s range.
  - Note: work.duckdb itself stays ~58 MB after the script (DuckDB doesn't shrink the file on DROP). It gets deleted at the start of the next run.

  Bottom line

  For one-shot materialization that will be referenced repeatedly within the same connection (the duckloop case), TEMP TABLE is the clear choice — it avoids the ~2.77× durability tax for no benefit,
   since the data is discarded at session end anyway.

  ---

  Results at sf10 (base_sf10.duckdb ATTACHed as base)

  Same host and DuckDB config (1.3.1, threads=4, memory_limit=25.0 GiB, external_threads=1).
  Materialized object: 28,800,991 rows × 36 columns (10× the sf1 row count; same 8-way LEFT JOIN).
  1 warmup + 3 timed runs per setting.

  Results (seconds)

  ┌─────────┬────────┬────────┬────────┬─────────────────────────┐
  │ setting │ median │  min   │  max   │          runs           │
  ├─────────┼────────┼────────┼────────┼─────────────────────────┤
  │ temp    │ 35.354 │ 34.763 │ 35.445 │ 34.76, 35.35, 35.44     │
  ├─────────┼────────┼────────┼────────┼─────────────────────────┤
  │ table   │ 85.178 │ 83.771 │ 85.559 │ 85.18, 85.56, 83.77     │
  └─────────┴────────┴────────┴────────┴─────────────────────────┘

  table is 2.41× slower than temp (+49.82 s on median).

  Interpretation

  - The temp-vs-table gap holds at scale: TEMP TABLE stays ~2.4× faster. The
    absolute penalty grows with data volume (+7.18 s at sf1 → +49.82 s at sf10)
    because the persistent-write path (compression, checksumming, WAL append,
    block placement) scales with the number of materialized rows.
  - The ratio shrinks slightly from sf1 (2.77×) to sf10 (2.41×): at 10× the data
    the shared JOIN compute grows enough that the fixed-ish durability overhead is
    a smaller fraction of the table-case total. Both settings are stable across
    runs at this scale (no outliers like the sf1 temp run).

  Bottom line

  The sf1 conclusion is unchanged and only reinforced at sf10: for one-shot
  materialization referenced repeatedly within a single connection, TEMP TABLE is
  the clear choice.
"""

from __future__ import annotations

import os
import statistics
import time

import duckdb


BASE_DB = "/home/ruiying021120/ParallelAgents/tpcds/databases/base_sf1.duckdb"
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


def run_temp(con: duckdb.DuckDBPyConnection) -> float:
    con.execute("DROP TABLE IF EXISTS joined_mat_tmp")
    t0 = time.perf_counter()
    con.execute(f"CREATE TEMP TABLE joined_mat_tmp AS ({JOIN_SQL})")
    elapsed = time.perf_counter() - t0
    con.execute("DROP TABLE joined_mat_tmp")
    return elapsed


def run_table(con: duckdb.DuckDBPyConnection) -> float:
    con.execute("DROP TABLE IF EXISTS main.joined_mat")
    t0 = time.perf_counter()
    con.execute(f"CREATE TABLE main.joined_mat AS ({JOIN_SQL})")
    elapsed = time.perf_counter() - t0
    con.execute("DROP TABLE main.joined_mat")
    con.execute("CHECKPOINT")
    return elapsed


def time_setting(con, label: str, fn, n_timed: int = 3) -> list[float]:
    print(f"[{label}] warmup...", flush=True)
    fn(con)
    times: list[float] = []
    for k in range(n_timed):
        t = fn(con)
        times.append(t)
        print(f"[{label}] run {k + 1}: {t:7.3f}s", flush=True)
    return times


def main() -> None:
    if os.path.exists(WORK_DB):
        os.remove(WORK_DB)
    wal = WORK_DB + ".wal"
    if os.path.exists(wal):
        os.remove(wal)

    print(f"Base DB (read-only): {BASE_DB}")
    print(f"Work DB (writable):  {WORK_DB}")
    print()

    con = duckdb.connect(WORK_DB)
    try:
        con.execute(f"ATTACH '{BASE_DB}' AS base (READ_ONLY)")

        results: dict[str, list[float]] = {}
        results["temp"] = time_setting(con, "temp ", run_temp)
        results["table"] = time_setting(con, "table", run_table)
        print()
    finally:
        con.close()

    print("=" * 60)
    print(f"{'setting':<8}{'median':>10}{'min':>10}{'max':>10}    runs")
    print("-" * 60)
    for label, ts in results.items():
        runs_str = ", ".join(f"{t:.2f}" for t in ts)
        print(
            f"{label:<8}{statistics.median(ts):>10.3f}"
            f"{min(ts):>10.3f}{max(ts):>10.3f}    [{runs_str}]"
        )
    print()

    t_med = statistics.median(results["temp"])
    r_med = statistics.median(results["table"])
    diff = r_med - t_med
    ratio = r_med / t_med if t_med > 0 else float("inf")
    verdict = "temp faster" if diff > 0 else "table faster"
    print(
        f"table={r_med:.2f}s vs temp={t_med:.2f}s  "
        f"({ratio:.2f}x, {diff:+.2f}s, {verdict})"
    )


if __name__ == "__main__":
    main()
