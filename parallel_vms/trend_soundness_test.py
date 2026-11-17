#!/usr/bin/env python3
"""Soundness check for the wrap_pool_pertable sampling techniques on trend_diagnosis.

For each regime, build cross_sales (trend.sql's prefix), show its size, run the
trend (with per-group size metadata), then add the ground-truth predicates to
cross_sales and run the trend again. Regimes:

  1. pertable100k, prefix reservoir-sub-sampled to 10k
  2. pertable1m,   prefix reservoir-sub-sampled to 100k
  3. pertable100k, no prefix sub-sampling
  4. pertable1m,   no prefix sub-sampling
  5. full sf100,   no sub-sampling (reference)

Sub-sampling replicates wrap_pool_pertable exactly: materialize cross_sales as a
regular table, then CREATE OR REPLACE ... USING SAMPLE reservoir(N ROWS).

pertable regimes run on a writable COPY of the cached sample (materialization
needs write); the full regime runs read-only via inline CTEs (30GB DB — no copy).
The cache is never modified. Latency is warm (not cold-cache-controlled).
"""
import os
import shutil
import time
from pathlib import Path

import duckdb

CACHE = Path.home() / "db_cache" / "trend_diagnosis" / "sf100"
SRC_100K = CACHE / "db.sample.pertable100k.rep0.duckdb"
SRC_1M = CACHE / "db.sample.pertable1m.duckdb"
SRC_FULL = CACHE / "db.duckdb"
SPILL = "/tmp/duckdb_spill"
MEM = "26GB"
THREADS = 4

CS_UI_BODY = """
  SELECT cs_item_sk,
         sum(cs_ext_list_price) AS sale,
         sum(cr_refunded_cash+cr_reversed_charge+cr_store_credit) AS refund
  FROM catalog_sales, catalog_returns
  WHERE cs_item_sk = cr_item_sk AND cs_order_number = cr_order_number
  GROUP BY cs_item_sk
  HAVING sum(cs_ext_list_price) > 2*sum(cr_refunded_cash+cr_reversed_charge+cr_store_credit)
"""

GT_PREDICATE = ("AND ib1.ib_lower_bound > ib2.ib_lower_bound\n"
                "AND hd2.hd_dep_count > hd1.hd_dep_count")


def xs_body(gt: str) -> str:
    """The cross_sales SELECT (references cs_ui as a CTE name). ``gt`` is '' or the
    ground-truth predicate block."""
    return f"""
  SELECT i_product_name product_name, i_item_sk item_sk, s_store_name store_name, s_zip store_zip,
         ad1.ca_street_number b_street_number, ad1.ca_street_name b_street_name, ad1.ca_city b_city, ad1.ca_zip b_zip,
         ad2.ca_street_number c_street_number, ad2.ca_street_name c_street_name, ad2.ca_city c_city, ad2.ca_zip c_zip,
         d1.d_year AS syear, d2.d_year AS fsyear, d3.d_year s2year,
         count(*) cnt, sum(ss_wholesale_cost) s1
  FROM store_sales, store_returns, cs_ui, date_dim d1, date_dim d2, date_dim d3,
       store, customer, customer_demographics cd1, customer_demographics cd2, promotion,
       household_demographics hd1, household_demographics hd2, customer_address ad1, customer_address ad2,
       income_band ib1, income_band ib2, item
  WHERE ss_store_sk = s_store_sk AND ss_sold_date_sk = d1.d_date_sk AND ss_customer_sk = c_customer_sk
    AND ss_cdemo_sk = cd1.cd_demo_sk AND ss_hdemo_sk = hd1.hd_demo_sk AND ss_addr_sk = ad1.ca_address_sk
    AND ss_item_sk = i_item_sk AND ss_item_sk = sr_item_sk AND ss_ticket_number = sr_ticket_number
    AND ss_item_sk = cs_ui.cs_item_sk AND c_current_cdemo_sk = cd2.cd_demo_sk AND c_current_hdemo_sk = hd2.hd_demo_sk
    AND c_current_addr_sk = ad2.ca_address_sk AND c_first_sales_date_sk = d2.d_date_sk AND c_first_shipto_date_sk = d3.d_date_sk
    AND ss_promo_sk = p_promo_sk AND hd1.hd_income_band_sk = ib1.ib_income_band_sk AND hd2.hd_income_band_sk = ib2.ib_income_band_sk
    AND cd1.cd_marital_status <> cd2.cd_marital_status
    {gt}
  GROUP BY i_product_name, i_item_sk, s_store_name, s_zip,
           ad1.ca_street_number, ad1.ca_street_name, ad1.ca_city, ad1.ca_zip,
           ad2.ca_street_number, ad2.ca_street_name, ad2.ca_city, ad2.ca_zip,
           d1.d_year, d2.d_year, d3.d_year
"""


def trend_main(tbl: str) -> str:
    """trend.sql's self-join, over table ``tbl``, with per-group size metadata."""
    return f"""
  SELECT cs1.syear AS year1, cs2.syear AS year2,
         SUM(cs1.s1)/SUM(cs1.cnt) AS avg_wholesale_price_year1,
         SUM(cs2.s1)/SUM(cs2.cnt) AS avg_wholesale_price_year2,
         COUNT(DISTINCT cs1.product_name || '|' || cs1.store_name) AS n_product_stores,
         COUNT(*) AS n_pairs,
         SUM(cs1.cnt) AS total_cnt_year1
  FROM {tbl} cs1, {tbl} cs2
  WHERE cs1.item_sk=cs2.item_sk AND cs2.syear=cs1.syear+1 AND cs2.cnt<=cs1.cnt
    AND cs1.store_name=cs2.store_name AND cs1.store_zip=cs2.store_zip
  GROUP BY cs1.syear, cs2.syear
  ORDER BY cs1.syear
"""


def cross_sales_cte(gt: str) -> str:
    return f"WITH cs_ui AS ({CS_UI_BODY}),\n     cross_sales AS ({xs_body(gt)})\n"


def _timed(con, sql):
    t0 = time.perf_counter()
    df = con.execute(sql).df()
    return df, time.perf_counter() - t0


def _config(con):
    con.execute(f"PRAGMA threads={THREADS}")
    con.execute(f"PRAGMA memory_limit='{MEM}'")
    con.execute(f"SET temp_directory='{SPILL}'")
    con.execute("PRAGMA disable_progress_bar")


def _show(title, df):
    print(f"\n--- {title} ---", flush=True)
    print(df.to_string(index=False), flush=True)


def run_pertable(label, src, subN):
    """pertable regime: copy the sample rw, materialize cross_sales(+gt) once, then
    (optionally) reservoir sub-sample to subN, and run the trend on each."""
    work = Path(f"/tmp/trend_work_{Path(src).stem}.duckdb")
    if work.exists():
        work.unlink()
    print(f"\n\n########## {label} ##########", flush=True)
    print(f"copying {Path(src).name} -> {work} (writable) ...", flush=True)
    shutil.copy2(str(src), str(work))
    con = duckdb.connect(str(work))
    _config(con)
    try:
        for gt_name, gt in (("cross_sales (no predicate)", ""), ("cross_sales + GT predicates", GT_PREDICATE)):
            base = "cross_sales" if not gt else "cross_sales_gt"
            _, t_mat = _timed(con, f"CREATE OR REPLACE TABLE {base} AS "
                                   f"WITH cs_ui AS ({CS_UI_BODY}) {xs_body(gt)}")
            n_full = con.execute(f"SELECT count(*) FROM {base}").fetchone()[0]
            print(f"\n[{gt_name}] size={n_full:,} rows  (materialize {t_mat:.2f}s)", flush=True)
            tbl = base
            if subN is not None:
                tbl = base + "_s"
                _, t_sub = _timed(con, f"CREATE OR REPLACE TABLE {tbl} AS "
                                       f"SELECT * FROM {base} USING SAMPLE reservoir({int(subN)} ROWS)")
                n_sub = con.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0]
                print(f"    sub-sampled to {n_sub:,} rows (target {int(subN):,}; reservoir {t_sub:.2f}s)", flush=True)
            df, t_q = _timed(con, trend_main(tbl))
            _show(f"TREND on {gt_name}{' [sub-sampled]' if subN else ''}  (query {t_q:.2f}s)", df)
    finally:
        con.close()
        if work.exists():
            work.unlink()


def run_full(label, src):
    """full regime: read-only, inline CTEs (no copy, no sub-sample)."""
    print(f"\n\n########## {label} ##########", flush=True)
    con = duckdb.connect(str(src), read_only=True)
    _config(con)
    try:
        for gt_name, gt in (("cross_sales (no predicate)", ""), ("cross_sales + GT predicates", GT_PREDICATE)):
            n_full, t_sz = _timed(con, cross_sales_cte(gt) + "SELECT count(*) AS n FROM cross_sales")
            n = int(n_full.iloc[0, 0])
            print(f"\n[{gt_name}] size={n:,} rows  (count {t_sz:.2f}s)", flush=True)
            df, t_q = _timed(con, cross_sales_cte(gt) + trend_main("cross_sales"))
            _show(f"TREND on {gt_name}  (query {t_q:.2f}s)", df)
    finally:
        con.close()


def main():
    os.makedirs(SPILL, exist_ok=True)
    print(f"duckdb {duckdb.__version__}; mem={MEM} threads={THREADS} spill={SPILL}", flush=True)
    for p in (SRC_100K, SRC_1M, SRC_FULL):
        print(f"  src {'OK ' if Path(p).is_file() else 'MISSING'} {p}", flush=True)

    run_pertable("REGIME 1: pertable100k, prefix sub-sample 10k", SRC_100K, 10_000)
    run_pertable("REGIME 2: pertable1m,  prefix sub-sample 100k", SRC_1M, 100_000)
    run_pertable("REGIME 3: pertable100k, NO prefix sub-sampling", SRC_100K, None)
    run_pertable("REGIME 4: pertable1m,  NO prefix sub-sampling", SRC_1M, None)
    run_full("REGIME 5: FULL sf100 (reference)", SRC_FULL)
    print("\n\n===== DONE =====", flush=True)


if __name__ == "__main__":
    main()
