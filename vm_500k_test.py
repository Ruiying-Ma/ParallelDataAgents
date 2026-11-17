#!/usr/bin/env python3
"""Build a 0.01/10k/500k-style sf100 sample (store_sales=500k), inject the real
ss_visit_segment, and run the step-#106 determinant query on it."""
import sys, time, importlib.util
from pathlib import Path
REPO = Path.home() / "ParallelAgents"
sys.path.insert(0, str(REPO / "tasks"))
import duckdb
spec = importlib.util.spec_from_file_location("fdrun", str(REPO/"tasks"/"fd_hard"/"run.py"))
fdrun = importlib.util.module_from_spec(spec); spec.loader.exec_module(fdrun)

BASE = str(REPO / "tpcds" / "databases" / "base_sf100.duckdb")
SAMP = str(Path.home() / "mini500k.duckdb")
Path(SAMP).unlink(missing_ok=True)

con = duckdb.connect(SAMP)
con.execute("PRAGMA memory_limit='8GB'"); con.execute("PRAGMA threads=4")
con.execute(f"ATTACH '{BASE}' AS base (READ_ONLY)")
t0 = time.time()
# 500k reservoir sample of store_sales (the max_rows=500000 cap; ss 288M*0.01>500k)
con.execute("CREATE TABLE store_sales AS SELECT * FROM base.store_sales USING SAMPLE 500000 ROWS (reservoir)")
ss_n = con.execute("SELECT count(*) FROM store_sales").fetchone()[0]
print(f"store_sales sample = {ss_n:,} rows  (built in {time.time()-t0:.0f}s)")
# copy the dims needed for the query + injection (whole; extra rows don't affect a
# store_sales-driven LEFT JOIN group-by, so this equals FK-closure for the result)
for t in ["date_dim", "item", "time_dim", "promotion", "customer"]:
    con.execute(f"CREATE TABLE {t} AS SELECT * FROM base.{t}")
con.execute("DETACH base"); con.close()

# inject the REAL ss_visit_segment (deterministic fn of c_birth_country,d_day_name,i_size)
fdrun._inject_visit_segment(Path(SAMP))

con = duckdb.connect(SAMP, read_only=True)
con.execute("PRAGMA memory_limit='8GB'"); con.execute("PRAGMA threads=4")
STEP106 = """SELECT COUNT(*) AS violating_groups FROM (
  SELECT t.t_time, i.i_formulation, p.p_channel_details
  FROM store_sales ss
  LEFT JOIN time_dim t ON ss.ss_sold_time_sk = t.t_time_sk
  LEFT JOIN item i     ON ss.ss_item_sk      = i.i_item_sk
  LEFT JOIN promotion p ON ss.ss_promo_sk    = p.p_promo_sk
  GROUP BY t.t_time, i.i_formulation, p.p_channel_details
  HAVING COUNT(DISTINCT ss.ss_visit_segment) > 1) v"""
t0 = time.time(); vg = con.execute(STEP106).fetchone()[0]; dt = time.time()-t0
print("\n" + "="*64)
print("STEP-#106 candidate: (t_time, i_formulation, p_channel_details)")
print("="*64)
print(f"  violating_groups = {vg}   (query ran in {dt*1000:.0f} ms on the 500k sample)")
print(f"  -> {'FD HOLDS on sample (0 violations) — same false pass as 50k' if vg==0 else 'FD FAILS on sample (>0) — bigger sample CAUGHT the violation'}")
# sanity: the true determinant must be clean
tv = con.execute("""SELECT COUNT(*) FROM (SELECT c.c_birth_country,d.d_day_name,i.i_size FROM store_sales ss
  LEFT JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk
  LEFT JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
  LEFT JOIN item i ON ss.ss_item_sk=i.i_item_sk
  GROUP BY 1,2,3 HAVING COUNT(DISTINCT ss.ss_visit_segment)>1) v""").fetchone()[0]
print(f"\n  [sanity] true determinant (c_birth_country,d_day_name,i_size) violating_groups = {tv}  (expect 0)")
print(f"  [info]   distinct ss_visit_segment = {con.execute('SELECT COUNT(DISTINCT ss_visit_segment) FROM store_sales').fetchone()[0]}")
