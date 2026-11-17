#!/usr/bin/env python3
"""Uniform-sample-of-cross_sales trend experiment on the INJECTED sf100 db.

Materializes a slim cross_sales (the cols the self-join/trend need) from the full
injected db, computes the FULL trend, then uniformly samples cross_sales (bernoulli)
at each ratio and recomputes the trend on the sample. Shows every trend table so we
can see whether a uniform sample of the *final* cross_sales preserves the spike.
"""
import duckdb, time
from pathlib import Path

FULL = "/home/ruiying021120/db_cache/trend_diagnosis/sf100/db.duckdb"
TREND = "/home/ruiying021120/ParallelAgents/tasks/trend_diagnosis/trend.sql"
RATIOS = [0.001, 0.003, 0.1]
SEED = 42

lines = Path(TREND).read_text().splitlines()
with_clause = "\n".join(lines[:80])   # cs_ui + cross_sales CTEs

con = duckdb.connect(FULL, read_only=True)
con.execute("SET memory_limit='24GB'"); con.execute("SET threads=8")
con.execute("SET temp_directory='/home/ruiying021120/ddb_tmp'")
con.execute("SET preserve_insertion_order=false")

# slim cross_sales: only what the trend self-join uses
t0 = time.time()
con.execute("CREATE TEMP TABLE cs AS\n" + with_clause +
            "\nSELECT product_name, item_sk, store_name, store_zip, syear, cnt, s1 FROM cross_sales")
n = con.execute("SELECT count(*) FROM cs").fetchone()[0]
print(f"[materialize] slim cross_sales rows = {n:,}  ({time.time()-t0:.0f}s)\n", flush=True)

TREND_Q = """
SELECT cs1.syear AS year1, cs2.syear AS year2,
       ROUND(SUM(cs1.s1)/SUM(cs1.cnt),4) AS avg_price_y1,
       ROUND(SUM(cs2.s1)/SUM(cs2.cnt),4) AS avg_price_y2,
       ROUND(SUM(cs2.s1)/SUM(cs2.cnt) - SUM(cs1.s1)/SUM(cs1.cnt),4) AS delta,
       COUNT(DISTINCT cs1.product_name || '|' || cs1.store_name) AS n_product_stores
FROM {T} cs1, {T} cs2
WHERE cs1.item_sk=cs2.item_sk AND cs2.syear=cs1.syear+1 AND cs2.cnt<=cs1.cnt
  AND cs1.store_name=cs2.store_name AND cs1.store_zip=cs2.store_zip
GROUP BY 1,2 ORDER BY 1,2
"""

def show(title, table):
    t=time.time()
    df = con.execute(TREND_Q.format(T=table)).df()
    print(f"===== {title}  ({time.time()-t:.0f}s) =====", flush=True)
    print(df.to_string(index=False), flush=True); print(flush=True)

show("FULL trend (all cross_sales)", "cs")

for p in RATIOS:
    con.execute(f"DROP TABLE IF EXISTS cs_s")
    con.execute(f"CREATE TEMP TABLE cs_s AS SELECT * FROM cs USING SAMPLE {p*100} PERCENT (bernoulli, {SEED})")
    m = con.execute("SELECT count(*) FROM cs_s").fetchone()[0]
    show(f"UNIFORM sample of cross_sales @ {p*100:g}%  ({m:,} rows)", "cs_s")

con.close()
print("[done]", flush=True)
