#!/usr/bin/env python3
"""Stratified-by-group sampling of the trend's join-pair 'details' table (sf100).

Builds the details table (join pairs), reports its size and per-group row counts,
then for each target ratio takes a stratified sample: at most K rows per group
(year-pair), K chosen so the total ~= ratio * |details|. Shows the trend of each.
"""
import duckdb, time
from pathlib import Path

FULL = "/home/ruiying021120/db_cache/trend_diagnosis/sf100/db.duckdb"
TREND = "/home/ruiying021120/ParallelAgents/tasks/trend_diagnosis/trend.sql"
RATIOS = [0.001, 0.003, 0.01]

with_clause = "\n".join(Path(TREND).read_text().splitlines()[:80])
con = duckdb.connect(FULL, read_only=True)
con.execute("SET memory_limit='24GB'"); con.execute("SET threads=8")
con.execute("SET temp_directory='/home/ruiying021120/ddb_tmp'")
con.execute("SET preserve_insertion_order=false")
con.execute("SELECT setseed(0.42)")

t0=time.time()
con.execute("CREATE TEMP TABLE cs AS\n" + with_clause +
            "\nSELECT product_name, item_sk, store_name, store_zip, syear, cnt, s1 FROM cross_sales")
con.execute("""
CREATE TEMP TABLE details AS
SELECT cs1.syear AS year1, cs2.syear AS year2,
       cs1.s1 AS s1_1, cs1.cnt AS cnt_1, cs2.s1 AS s1_2, cs2.cnt AS cnt_2,
       cs1.product_name AS product_name, cs1.store_name AS store_name
FROM cs cs1, cs cs2
WHERE cs1.item_sk=cs2.item_sk AND cs2.syear=cs1.syear+1 AND cs2.cnt<=cs1.cnt
  AND cs1.store_name=cs2.store_name AND cs1.store_zip=cs2.store_zip
""")
size = con.execute("SELECT count(*) FROM details").fetchone()[0]
print(f"[Q1] full details size (join pairs) = {size:,}  ({time.time()-t0:.0f}s)\n", flush=True)

print("[Q2] rows per group (year-pair):", flush=True)
grp = con.execute("SELECT year1,year2,count(*) AS rows FROM details GROUP BY 1,2 ORDER BY 1,2").df()
print(grp.to_string(index=False), flush=True)
ngroups = len(grp)
print(f"  ({ngroups} groups)\n", flush=True)

TREND_Q = """
SELECT year1, year2,
       ROUND(SUM(s1_1)/SUM(cnt_1),4) AS avg_y1,
       ROUND(SUM(s1_2)/SUM(cnt_2),4) AS avg_y2,
       ROUND(SUM(s1_2)/SUM(cnt_2) - SUM(s1_1)/SUM(cnt_1),4) AS delta,
       COUNT(DISTINCT product_name||'|'||store_name) AS n_product_stores,
       count(*) AS rows
FROM {T} GROUP BY 1,2 ORDER BY 1,2
"""
def show(title, table):
    print(f"===== {title} =====", flush=True)
    print(con.execute(TREND_Q.format(T=table)).df().to_string(index=False), flush=True); print(flush=True)

for r in RATIOS:
    target = round(r*size)
    K = max(1, round(target/ngroups))   # at most K rows per group -> total ~= target
    con.execute("DROP TABLE IF EXISTS strat")
    con.execute(f"""CREATE TEMP TABLE strat AS
      SELECT * EXCLUDE(rn) FROM (
        SELECT *, row_number() OVER (PARTITION BY year1,year2 ORDER BY random()) AS rn FROM details
      ) WHERE rn <= {K}""")
    sz = con.execute("SELECT count(*) FROM strat").fetchone()[0]
    print(f"[ratio {r:g}] target≈{target:,} rows, cap K={K:,}/group -> actual sample = {sz:,} "
          f"({sz/size*100:.3f}% of details)", flush=True)
    show(f"STRATIFIED-by-group trend @ ~{r*100:g}% (K={K:,}/group)", "strat")

con.close(); print("[done]", flush=True)
