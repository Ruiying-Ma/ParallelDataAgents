#!/usr/bin/env python3
"""For a given ratio (arg, default 0.002): ensure the small sample is cached
(build+save if missing), score GT + wrong candidates (hardened metric.sql), and
benchmark trend.sql (3 runs). Run on a worker; trend.sql/metric.sql in ~/td_score."""
import os, sys, time, importlib.util, duckdb
from pathlib import Path
HOME = Path.home()
sys.path.insert(0, "/home/ruiying021120/ParallelAgents/tasks")
import _db_cache
spec = importlib.util.spec_from_file_location("sdb", "/home/ruiying021120/ParallelAgents/tasks/trend_diagnosis/_sample_db.py")
sdb = importlib.util.module_from_spec(spec); spec.loader.exec_module(sdb)
TASK, SF = "trend_diagnosis", "100"
RATIO = float(sys.argv[1]) if len(sys.argv) > 1 else 0.002
MN, MX = 1000, 50000
full = _db_cache.cached_full_db(TASK, SF)

# 1. ensure cached
if _db_cache.cached_sample(TASK, SF, "db.sample.duckdb", RATIO, MN, MX):
    print(f"[cache] {RATIO} already cached", flush=True)
else:
    print(f"[build] building + caching {RATIO} ...", flush=True)
    built = sdb.build(str(full), sample_ratio=RATIO, min_rows=MN, max_rows=MX)
    _db_cache.save_sample(TASK, SF, "db.sample.duckdb", RATIO, MN, MX, built)
    for p in (built, built + ".sizes.json"):
        try: os.remove(p)
        except OSError: pass
    print(f"[build] cached {RATIO}", flush=True)
path = str(_db_cache.sample_cache_path(TASK, SF, "db.sample.duckdb", RATIO, MN, MX))
szMB = os.path.getsize(path) / 1e6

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

# 3. benchmark FIRST (before scoring warms things further)
c = duckdb.connect(path)
ts = []
for i in range(3):
    t0 = time.perf_counter(); c.execute(trend).fetchall(); ts.append(time.perf_counter() - t0)
print(f"\n[bench] ratio={RATIO} size={szMB:.0f}MB  trend.sql runs={[round(x,2) for x in ts]}s  warm(min)={min(ts):.2f}s", flush=True)

# 2. score candidates
c.execute("CREATE OR REPLACE TEMP TABLE F AS " + trend)
sup = c.execute("SELECT n_product_stores FROM F WHERE year1=2001").fetchone()[0]
print(f"\n=== ratio {RATIO}  support(2001->02)={sup:,}  (hardened metric; PASS=EP>=0.8, conc>=3.5) ===")
print(f"  {'candidate':20s} {'EP':>8s} {'concentration':>14s}")
rows = {}
for n, p in PREDS.items():
    c.execute("CREATE OR REPLACE TEMP TABLE S AS " + wp(p, False))
    c.execute("CREATE OR REPLACE TEMP TABLE C AS " + wp(p, True))
    r = c.execute(metric).df(); ep, co = float(r["explanatory_power"][0]), float(r["concentration"][0])
    rows[n] = (ep, co)
    print(f"  {n:20s} {ep:8.3f} {co:14.3f}{'   <-- GT' if n.startswith('GT') else ''}")
c.close()
wrong = {k: v for k, v in rows.items() if not k.startswith("GT")}
bE = max(wrong, key=lambda k: wrong[k][0]); bC = max(wrong, key=lambda k: wrong[k][1])
print(f"  best non-GT:  EP -> {bE} ({wrong[bE][0]:.3f})   concentration -> {bC} ({wrong[bC][1]:.3f})")
