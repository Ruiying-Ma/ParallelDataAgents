#!/usr/bin/env python3
"""trend.sql with `customer` + `customer_address` removed (and the customer-fed
current-attribute chain cd2/hd2/ad2/d2/d3 that depends on it). KEEPS store, cd1
(customer_demographics, sale-time), hd1, ib1, promotion, item, date_dim d1.
Self-join = item + consecutive year. Runs pertable100k + pertable1m (no full)."""
import os, shutil, time
from pathlib import Path
import duckdb

CACHE = Path.home() / "db_cache" / "trend_diagnosis" / "sf100"
SRC = {"pertable100k": CACHE / "db.sample.pertable100k.rep0.duckdb",
       "pertable1m":   CACHE / "db.sample.pertable1m.duckdb"}
MEM, THREADS = "26GB", 4

CROSS_SALES = """
CREATE OR REPLACE TABLE cross_sales AS
SELECT i_product_name product_name, i_item_sk item_sk, s_store_name store_name, s_zip store_zip,
       d1.d_year AS syear, count(*) cnt, sum(ss_wholesale_cost) s1
FROM store_sales, date_dim d1, store, customer_demographics cd1, promotion,
     household_demographics hd1, income_band ib1, item
WHERE ss_store_sk = s_store_sk AND ss_sold_date_sk = d1.d_date_sk
  AND ss_cdemo_sk = cd1.cd_demo_sk AND ss_hdemo_sk = hd1.hd_demo_sk
  AND ss_item_sk = i_item_sk
  AND ss_promo_sk = p_promo_sk AND hd1.hd_income_band_sk = ib1.ib_income_band_sk
GROUP BY i_product_name, i_item_sk, s_store_name, s_zip, d1.d_year
"""
TREND = """
SELECT cs1.syear year1, cs2.syear year2,
       SUM(cs1.s1)/SUM(cs1.cnt) AS avg_wp_y1,
       SUM(cs2.s1)/SUM(cs2.cnt) AS avg_wp_y2,
       COUNT(DISTINCT cs1.product_name || '|' || cs1.store_name) AS n_product_stores,
       COUNT(*) AS n_pairs
FROM cross_sales cs1, cross_sales cs2
WHERE cs1.item_sk = cs2.item_sk AND cs2.syear = cs1.syear + 1
GROUP BY cs1.syear, cs2.syear ORDER BY cs1.syear
"""


def run(label, src):
    print(f"\n########## {label} ##########", flush=True)
    work = Path(f"/tmp/nca_{Path(src).stem}.duckdb")
    if work.exists(): work.unlink()
    shutil.copy2(str(src), str(work))
    con = duckdb.connect(str(work))
    con.execute(f"PRAGMA threads={THREADS}"); con.execute(f"PRAGMA memory_limit='{MEM}'")
    con.execute("SET temp_directory='/tmp/duckdb_spill_nca'")
    try:
        t=time.perf_counter(); con.execute(CROSS_SALES); tmat=time.perf_counter()-t
        n=con.execute("SELECT count(*) FROM cross_sales").fetchone()[0]
        print(f"[cross_sales] size={n:,} rows  (materialize {tmat:.2f}s)", flush=True)
        t=time.perf_counter(); df=con.execute(TREND).df(); tq=time.perf_counter()-t
        print(f"--- TREND (query {tq:.2f}s) ---", flush=True)
        print(df.to_string(index=False) if len(df) else "(empty)", flush=True)
    finally:
        con.close(); work.unlink(missing_ok=True)


def main():
    os.makedirs("/tmp/duckdb_spill_nca", exist_ok=True)
    print(f"duckdb {duckdb.__version__}; customer + customer_address removed", flush=True)
    run("pertable100k (no sub-sample)", SRC["pertable100k"])
    run("pertable1m  (no sub-sample)", SRC["pertable1m"])
    print("\n===== DONE =====", flush=True)


if __name__ == "__main__":
    main()
