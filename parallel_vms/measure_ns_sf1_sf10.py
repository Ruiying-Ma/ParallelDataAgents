#!/usr/bin/env python3
"""Build full sf1 and sf10 injected DBs and measure n_product_stores at the spike
pair for the full cohort (n_f) and the GT subgroup (n_s = ib2<ib1 AND hd2>hd1)."""
import duckdb, os, shutil, time

TD = os.path.expanduser("~/ParallelAgents/tasks/trend_diagnosis")
TREND  = open(f"{TD}/trend.sql").read().rstrip().rstrip(";")
METRIC = open(f"{TD}/metric.sql").read()
MODIFY = open(f"{TD}/modify_db.sql").read()
GT     = open(f"{TD}/ground_truth.sql").read().strip().rstrip(";")
ANCHOR = "AND cd1.cd_marital_status <> cd2.cd_marital_status"
BUILD  = os.path.expanduser("~/ddb_build"); os.makedirs(BUILD, exist_ok=True)
TMP    = os.path.expanduser("~/ddb_tmp");   os.makedirs(TMP, exist_ok=True)

def with_pred(pred, neg):
    return TREND.replace(ANCHOR, ANCHOR + ("\n AND NOT (" if neg else "\n AND (") + pred + ")")

DIAG = """
WITH d AS (
  SELECT F.year1,
         F.avg_wholesale_price_year2 - F.avg_wholesale_price_year1 AS d_f,
         F.n_product_stores AS n_f,
         S.avg_wholesale_price_year2 - S.avg_wholesale_price_year1 AS d_s,
         S.n_product_stores AS n_s,
         C.avg_wholesale_price_year2 - C.avg_wholesale_price_year1 AS d_c
  FROM F LEFT JOIN S ON S.year1=F.year1 AND S.year2=F.year2
         LEFT JOIN C ON C.year1=F.year1 AND C.year2=F.year2),
sup AS (SELECT *, n_f >= 0.10*MAX(n_f) OVER () AS supported FROM d),
spk AS (SELECT *, supported AND d_f = MAX(CASE WHEN supported THEN d_f END) OVER () AS is_spike FROM sup)
SELECT MAX(year1) FILTER (WHERE is_spike) AS spike_year1,
       MAX(n_f) FILTER (WHERE is_spike) AS nf,
       MAX(n_s) FILTER (WHERE is_spike) AS ns,
       MAX(d_f) FILTER (WHERE is_spike) AS df,
       MAX(d_s) FILTER (WHERE is_spike) AS ds,
       MAX(d_c) FILTER (WHERE is_spike) AS dc,
       AVG(d_f) FILTER (WHERE supported AND NOT is_spike) AS base
FROM spk;
"""

for sf in [1, 10]:
    t0 = time.time()
    base = f"{BUILD}/base_sf{sf}.duckdb"
    inj  = f"{BUILD}/inj_sf{sf}.duckdb"
    if not os.path.exists(base):
        print(f"[sf{sf}] dsdgen ...", flush=True)
        cg = duckdb.connect(base); cg.execute("INSTALL tpcds"); cg.execute("LOAD tpcds")
        cg.execute(f"CALL dsdgen(sf={sf})"); cg.close()
    if os.path.exists(inj): os.remove(inj)
    shutil.copy(base, inj)
    c = duckdb.connect(inj)
    c.execute("SET memory_limit='12GB'"); c.execute("SET threads=6")
    c.execute(f"SET temp_directory='{TMP}'")
    c.execute(MODIFY)
    c.execute("CREATE OR REPLACE TEMP TABLE F AS " + TREND)
    c.execute("CREATE OR REPLACE TEMP TABLE S AS " + with_pred(GT, False))
    c.execute("CREATE OR REPLACE TEMP TABLE C AS " + with_pred(GT, True))
    yr, nf, ns, df, ds, dc, bse = c.execute(DIAG).fetchone()
    ep   = (df - dc) / (df - bse) if None not in (df, dc, bse) and df != bse else float('nan')
    conc = (ds - bse) / (df - bse) if None not in (df, ds, bse) and df != bse else float('nan')
    share = (ns / nf) if (ns and nf) else 0.0
    print(f"\n######## sf{sf}  (built+measured in {time.time()-t0:.0f}s) ########", flush=True)
    print(f"  spike year-pair : {yr}->{yr+1}")
    print(f"  n_f (full cohort n_product_stores)   = {nf:,}")
    print(f"  n_s (GT subgroup n_product_stores)   = {int(ns):,}")
    print(f"  share  n_s/n_f                        = {share*100:.2f}%")
    print(f"  sanity: EP = {ep:.3f}   concentration = {conc:.3f}", flush=True)
    c.close()
print("\n[done]")
