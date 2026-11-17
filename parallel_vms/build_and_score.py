#!/usr/bin/env python3
"""Ensure the 0.001 small sample is cached (build+save if missing), then score
GT + wrong candidates on the 0.001, 0.003 small samples and the 0.01 large sample
using the (hardened) metric.sql from ~/td_score. Run on a worker."""
import os, sys, importlib.util, duckdb
from pathlib import Path
HOME = Path.home()
sys.path.insert(0, "/home/ruiying021120/ParallelAgents/tasks")
import _db_cache
spec = importlib.util.spec_from_file_location("sdb", "/home/ruiying021120/ParallelAgents/tasks/trend_diagnosis/_sample_db.py")
sdb = importlib.util.module_from_spec(spec); spec.loader.exec_module(sdb)
TASK, SF = "trend_diagnosis", "100"

fulldb = _db_cache.cached_full_db(TASK, SF)
# 1. ensure 0.001 small sample is cached
if not _db_cache.cached_sample(TASK, SF, "db.sample.duckdb", 0.001, 1000, 50000):
    print("[build] 0.001 small sample not cached -> building + caching ...", flush=True)
    built = sdb.build(str(fulldb), sample_ratio=0.001, min_rows=1000, max_rows=50000)
    _db_cache.save_sample(TASK, SF, "db.sample.duckdb", 0.001, 1000, 50000, built)
    for p in (built, built + ".sizes.json"):
        try: os.remove(p)
        except OSError: pass
    print("[build] cached 0.001", flush=True)
else:
    print("[build] 0.001 already cached", flush=True)

trend = (HOME / "td_score/trend.sql").read_text().rstrip().rstrip(";")
metric = (HOME / "td_score/metric.sql").read_text()
A = "AND cd1.cd_marital_status <> cd2.cd_marital_status"
PREDS = {
    "GT (income∧deps)":  "ib2.ib_lower_bound < ib1.ib_lower_bound AND hd2.hd_dep_count > hd1.hd_dep_count",
    "income-only":       "ib2.ib_lower_bound < ib1.ib_lower_bound",
    "deps-only":         "hd2.hd_dep_count > hd1.hd_dep_count",
    "gender=F":          "cd1.cd_gender = 'F'",
    "cur-marital=M":     "cd2.cd_marital_status = 'M'",
    "i_current_price>50":"i_current_price > 50",
}
def wp(p, neg): return trend.replace(A, A + ("\n AND NOT (" if neg else "\n AND (") + p + ")")
def score(dbfile, label):
    c = duckdb.connect(dbfile)
    c.execute("CREATE OR REPLACE TEMP TABLE F AS " + trend)
    sup = c.execute("SELECT n_product_stores FROM F WHERE year1=2001").fetchone()
    sup = sup[0] if sup else 0
    print(f"\n===== {label}   F-support(2001->02) = {sup:,} =====")
    print(f"  {'candidate':20s} {'EP':>8s} {'concentration':>14s}")
    rows = {}
    for n, p in PREDS.items():
        c.execute("CREATE OR REPLACE TEMP TABLE S AS " + wp(p, False))
        c.execute("CREATE OR REPLACE TEMP TABLE C AS " + wp(p, True))
        r = c.execute(metric).df()
        ep, co = float(r["explanatory_power"][0]), float(r["concentration"][0])
        rows[n] = (ep, co)
        print(f"  {n:20s} {ep:8.3f} {co:14.3f}{'   <-- GT' if n.startswith('GT') else ''}")
    c.close()
    wrong = {k: v for k, v in rows.items() if not k.startswith("GT")}
    bE = max(wrong, key=lambda k: wrong[k][0]); bC = max(wrong, key=lambda k: wrong[k][1])
    print(f"  best non-GT:  EP -> {bE} ({wrong[bE][0]:.3f})   concentration -> {bC} ({wrong[bC][1]:.3f})")

for label, (out, ratio, mn, mx) in [
    ("SMALL 0.001", ("db.sample.duckdb", 0.001, 1000, 50000)),
    ("SMALL 0.003", ("db.sample.duckdb", 0.003, 1000, 50000)),
    ("LARGE 0.01",  ("db.sample.large.duckdb", 0.01, 10000, 500000)),
]:
    path = _db_cache.sample_cache_path(TASK, SF, out, ratio, mn, mx)
    if os.path.exists(str(path)):
        score(str(path), label)
    else:
        print(f"\n{label}: MISSING ({path})")
