#!/usr/bin/env python3
"""Prototype + test the subgroup support gate for metric.sql.

For each cached sample (0.05 large, 0.01, 0.001 small), and for a set of candidate
predicates, compute at the spike year-pair:
    n_f  = full cohort's n_product_stores
    n_s  = subgroup's n_product_stores  (share = n_s / n_f)
    EP, concentration (the CURRENT metric)
Then show what the NEW gate would do:
    subgroup's d_s is only credited if  n_s >= 0.05*n_f  (share)  AND  n_s >= FLOOR (absolute)
Goal: confirm GT still PASSES, a thin decoy FAILS, and pick a safe FLOOR.
"""
import duckdb, os

CACHE = os.path.expanduser("~/db_cache/trend_diagnosis/sf100")
SAMPLES = [
    ("0.05 large", "db.sample.large.duckdb__r0.05_min10000_max500000"),
    ("0.01 small", "db.sample.duckdb__r0.01_min1000_max50000"),
    ("0.001 small","db.sample.duckdb__r0.001_min1000_max50000"),
]
TREND = open(os.path.expanduser("~/ParallelAgents/tasks/trend_diagnosis/trend.sql")).read().rstrip().rstrip(";")
ANCHOR = "AND cd1.cd_marital_status <> cd2.cd_marital_status"

def with_pred(pred, neg):
    return TREND.replace(ANCHOR, ANCHOR + ("\n AND NOT (" if neg else "\n AND (") + pred + ")")

CANDS = {
  "GT (income< AND deps>)": "ib2.ib_lower_bound < ib1.ib_lower_bound AND hd2.hd_dep_count > hd1.hd_dep_count",
  "income-only (ib2<ib1)":  "ib2.ib_lower_bound < ib1.ib_lower_bound",
  "deps-only (hd2>hd1)":    "hd2.hd_dep_count > hd1.hd_dep_count",
  "THIN corner cell":       ("ib1.ib_lower_bound=170001 AND ib2.ib_lower_bound=30001 "
                             "AND hd1.hd_dep_count=0 AND hd2.hd_dep_count=9"),
  "THIN noise county":      "ad2.ca_county = 'Kleberg County'",
}

# diagnostic version of metric.sql: expose n_f/n_s at the spike pair + raw pieces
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
SELECT MAX(n_f) FILTER (WHERE is_spike) AS nf,
       MAX(n_s) FILTER (WHERE is_spike) AS ns,
       MAX(d_f) FILTER (WHERE is_spike) AS df,
       MAX(d_s) FILTER (WHERE is_spike) AS ds,
       MAX(d_c) FILTER (WHERE is_spike) AS dc,
       AVG(d_f) FILTER (WHERE supported AND NOT is_spike) AS base
FROM spk;
"""

FLOORS = [0, 100, 500, 1000, 5000]

for label, fname in SAMPLES:
    path = os.path.join(CACHE, fname)
    if not os.path.exists(path):
        print(f"\n##### {label}: MISSING\n"); continue
    c = duckdb.connect(path, read_only=True)
    c.execute("SET memory_limit='12GB'"); c.execute("SET threads=6")
    c.execute("SET temp_directory='/home/ruiying021120/ddb_tmp'")
    c.execute("CREATE OR REPLACE TEMP TABLE F AS " + TREND)
    print(f"\n################## {label} ##################")
    print(f"  {'candidate':26s}{'n_f':>9s}{'n_s':>9s}{'share%':>8s}{'EP':>7s}{'conc':>7s}  {'PASS(old)':>9s}   gate: share>=5% & n_s>=FLOOR")
    for name, pred in CANDS.items():
        c.execute("CREATE OR REPLACE TEMP TABLE S AS " + with_pred(pred, False))
        c.execute("CREATE OR REPLACE TEMP TABLE C AS " + with_pred(pred, True))
        nf, ns, df, ds, dc, base = c.execute(DIAG).fetchone()
        if nf is None or df is None or base is None or df == base:
            print(f"  {name:26s}   (degenerate: no spike / df==base)"); continue
        ns = ns or 0
        share = ns / nf if nf else 0.0
        ep = (df - dc) / (df - base) if dc is not None else float('nan')
        conc = (ds - base) / (df - base) if ds is not None else float('nan')
        pass_old = (ep >= 0.8 and conc >= 3.5)
        # NEW gate: which floors keep this subgroup credited?
        share_ok = share >= 0.05
        kept = [f for f in FLOORS if (share_ok and ns >= f)]
        if not share_ok:
            gate = "KILLED by share<5%"
        else:
            gate = "kept at FLOOR<=" + str(max(kept)) if kept else "KILLED by share (floor=0 only)"
            # express as: passes floors up to X
            maxfloor = max([f for f in FLOORS if ns >= f]) if any(ns>=f for f in FLOORS) else -1
            gate = f"share=OK; survives FLOOR up to {maxfloor}"
        print(f"  {name:26s}{nf:9.0f}{ns:9.0f}{share*100:8.2f}{ep:7.2f}{conc:7.2f}  {str(pass_old):>9s}   {gate}")
    c.close()
print("\n[done]")
