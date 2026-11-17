#!/usr/bin/env python3
"""Measure the ground-truth predicate's EP + concentration on one or more dbs,
using the hardened metric.sql. Args: label path [label path ...].
Env TREND_DIR = dir holding trend.sql + metric.sql.
Handles read-only (444) cache files (chmod u+w around the run, restored after) and
sets spill pragmas so the full sf100 trend doesn't OOM."""
import os, sys, duckdb
TD = os.environ["TREND_DIR"]
trend = open(os.path.join(TD, "trend.sql")).read().rstrip().rstrip(";")
metric = open(os.path.join(TD, "metric.sql")).read()
A = "AND cd1.cd_marital_status <> cd2.cd_marital_status"
# Predicate to score: override via PRED env; default = the ground-truth cohort.
GT = os.environ.get("PRED", "ib2.ib_lower_bound < ib1.ib_lower_bound AND hd2.hd_dep_count > hd1.hd_dep_count")
def wp(neg): return trend.replace(A, A + ("\n AND NOT (" if neg else "\n AND (") + GT + ")")
args = sys.argv[1:]
print(f"{'db':16s} {'support(2001>02)':>16s} {'GT_EP':>8s} {'GT_conc':>9s}", flush=True)
for i in range(0, len(args), 2):
    label, path = args[i], args[i+1]
    if not os.path.exists(path):
        print(f"{label:16s}  MISSING: {path}", flush=True); continue
    ro = not os.access(path, os.W_OK)
    if ro:
        try: os.chmod(path, 0o644)
        except OSError: ro = False
    try:
        c = duckdb.connect(path)
        for pg in ("SET temp_directory='/tmp/duck_spill'",
                   "SET preserve_insertion_order=false",
                   "SET memory_limit='24GB'"):
            try: c.execute(pg)
            except Exception: pass
        c.execute("CREATE OR REPLACE TEMP TABLE F AS " + trend)
        s = c.execute("SELECT n_product_stores FROM F WHERE year1=2001").fetchone()
        sup = s[0] if s else 0
        c.execute("CREATE OR REPLACE TEMP TABLE S AS " + wp(False))
        c.execute("CREATE OR REPLACE TEMP TABLE C AS " + wp(True))
        r = c.execute(metric).df()
        ep, co = float(r["explanatory_power"][0]), float(r["concentration"][0])
        print(f"{label:16s} {sup:>16,} {ep:>8.3f} {co:>9.3f}", flush=True)
        c.close()
    finally:
        if ro:
            try: os.chmod(path, 0o444)
            except OSError: pass
