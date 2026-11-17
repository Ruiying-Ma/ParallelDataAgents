#!/usr/bin/env python3
"""Minimal cross_sales for the item+consecutive-year trend: strip store + the
whole customer/demographic/address chain (they only fed dropped columns) — keep
just store_sales x date_dim(year) x item x cs_ui(catalog). Goal: confirm
cross_sales is non-empty on pertable100k (the under-sampled dims were the killers).
Runs pertable100k + pertable1m (no full)."""
import os, shutil, time
from pathlib import Path
import duckdb

CACHE = Path.home() / "db_cache" / "trend_diagnosis" / "sf100"
SRC = {"pertable100k": CACHE / "db.sample.pertable100k.rep0.duckdb",
       "pertable1m":   CACHE / "db.sample.pertable1m.duckdb"}
MEM, THREADS = "26GB", 4

CROSS_SALES = """
CREATE OR REPLACE TABLE cross_sales AS
WITH cs_ui AS (SELECT cs_item_sk FROM catalog_sales GROUP BY cs_item_sk)
SELECT i_product_name product_name, i_item_sk item_sk, d1.d_year AS syear,
       count(*) cnt, sum(ss_wholesale_cost) s1
FROM store_sales, cs_ui, date_dim d1, item
WHERE ss_sold_date_sk = d1.d_date_sk
  AND ss_item_sk = i_item_sk
  AND ss_item_sk = cs_ui.cs_item_sk
GROUP BY i_product_name, i_item_sk, d1.d_year
"""
TREND = """
SELECT cs1.syear year1, cs2.syear year2,
       SUM(cs1.s1)/SUM(cs1.cnt) AS avg_wp_y1,
       SUM(cs2.s1)/SUM(cs2.cnt) AS avg_wp_y2,
       COUNT(DISTINCT cs1.product_name) AS n_products, COUNT(*) AS n_pairs
FROM cross_sales cs1, cross_sales cs2
WHERE cs1.item_sk = cs2.item_sk AND cs2.syear = cs1.syear + 1
GROUP BY cs1.syear, cs2.syear ORDER BY cs1.syear
"""


def run(label, src):
    print(f"\n########## {label} ##########", flush=True)
    work = Path(f"/tmp/min_{Path(src).stem}.duckdb")
    if work.exists(): work.unlink()
    shutil.copy2(str(src), str(work))
    con = duckdb.connect(str(work))
    con.execute(f"PRAGMA threads={THREADS}"); con.execute(f"PRAGMA memory_limit='{MEM}'")
    con.execute("SET temp_directory='/tmp/duckdb_spill_min'")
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
    os.makedirs("/tmp/duckdb_spill_min", exist_ok=True)
    print(f"duckdb {duckdb.__version__}; minimal cross_sales (store + customer-chain removed)", flush=True)
    run("pertable100k (no sub-sample)", SRC["pertable100k"])
    run("pertable1m  (no sub-sample)", SRC["pertable1m"])
    print("\n===== DONE =====", flush=True)


if __name__ == "__main__":
    main()
