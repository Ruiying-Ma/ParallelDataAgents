#!/usr/bin/env python3
"""Item-entity sampling of the trend's JOIN-PAIR 'details' table on injected sf100.

1. materialize slim cross_sales, then the DETAILS table = the self-join pairs
   (cs1,cs2) that feed the trend (before GROUP BY).
2. report details size + #distinct items.
3. for each ratio: uniformly sample ITEMS, keep only those items' pair-rows, then
   show the sampled-details size and the trend computed on it.
"""
import duckdb, time
from pathlib import Path

FULL = "/home/ruiying021120/db_cache/trend_diagnosis/sf100/db.duckdb"
TREND = "/home/ruiying021120/ParallelAgents/tasks/trend_diagnosis/trend.sql"
RATIOS = [0.001, 0.003, 0.01]
SEED = 42

with_clause = "\n".join(Path(TREND).read_text().splitlines()[:80])
con = duckdb.connect(FULL, read_only=True)
con.execute("SET memory_limit='24GB'"); con.execute("SET threads=8")
con.execute("SET temp_directory='/home/ruiying021120/ddb_tmp'")
con.execute("SET preserve_insertion_order=false")

t0 = time.time()
con.execute("CREATE TEMP TABLE cs AS\n" + with_clause +
            "\nSELECT product_name, item_sk, store_name, store_zip, syear, cnt, s1 FROM cross_sales")
print(f"[cross_sales] {con.execute('SELECT count(*) FROM cs').fetchone()[0]:,} rows ({time.time()-t0:.0f}s)", flush=True)

# DETAILS = the join pairs (before GROUP BY); keep just what the trend needs + item_sk
t0 = time.time()
con.execute("""
CREATE TEMP TABLE details AS
SELECT cs1.item_sk AS item_sk, cs1.syear AS year1, cs2.syear AS year2,
       cs1.s1 AS s1_1, cs1.cnt AS cnt_1, cs2.s1 AS s1_2, cs2.cnt AS cnt_2,
       cs1.product_name AS product_name, cs1.store_name AS store_name
FROM cs cs1, cs cs2
WHERE cs1.item_sk=cs2.item_sk AND cs2.syear=cs1.syear+1 AND cs2.cnt<=cs1.cnt
  AND cs1.store_name=cs2.store_name AND cs1.store_zip=cs2.store_zip
""")
size = con.execute("SELECT count(*) FROM details").fetchone()[0]
nitem = con.execute("SELECT count(DISTINCT item_sk) FROM details").fetchone()[0]
print(f"\n[Q1] full details table size (join pairs) = {size:,}   ({time.time()-t0:.0f}s)", flush=True)
print(f"[Q2] distinct items in details            = {nitem:,}\n", flush=True)

TREND_Q = """
SELECT year1, year2,
       ROUND(SUM(s1_1)/SUM(cnt_1),4) AS avg_y1,
       ROUND(SUM(s1_2)/SUM(cnt_2),4) AS avg_y2,
       ROUND(SUM(s1_2)/SUM(cnt_2) - SUM(s1_1)/SUM(cnt_1),4) AS delta,
       COUNT(DISTINCT product_name||'|'||store_name) AS n_product_stores
FROM {T} GROUP BY 1,2 ORDER BY 1,2
"""
def show(title, table):
    df = con.execute(TREND_Q.format(T=table)).df()
    print(f"===== {title} =====", flush=True)
    print(df.to_string(index=False), flush=True); print(flush=True)

show("FULL-details trend (sanity; should match the full trend)", "details")

for p in RATIOS:
    con.execute("DROP TABLE IF EXISTS items_p"); con.execute("DROP TABLE IF EXISTS details_p")
    con.execute(f"CREATE TEMP TABLE items_p AS "
                f"SELECT item_sk FROM (SELECT DISTINCT item_sk FROM details) "
                f"USING SAMPLE {p*100} PERCENT (bernoulli, {SEED})")
    ni = con.execute("SELECT count(*) FROM items_p").fetchone()[0]
    con.execute("CREATE TEMP TABLE details_p AS SELECT * FROM details WHERE item_sk IN (SELECT item_sk FROM items_p)")
    sz = con.execute("SELECT count(*) FROM details_p").fetchone()[0]
    print(f"[ratio {p:g}] sampled items = {ni:,} ({ni/nitem*100:.3f}% of items) ; "
          f"sampled-details rows = {sz:,} ({sz/size*100:.3f}% of details)", flush=True)
    show(f"ITEM-sampled trend @ items~{p*100:g}%", "details_p")

con.close(); print("[done]", flush=True)
