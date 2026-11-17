#!/usr/bin/env python3
"""1) ensure the 0.003 sample is cached (build+save if missing).
   2) benchmark trend.sql (the full F trend query) on the 0.001, 0.003, 0.01 cached
      samples: run 3x each (1st cold, then warm), report per-run + min.
Run on a worker. trend.sql read from ~/td_score/trend.sql."""
import os, sys, time, importlib.util, duckdb
from pathlib import Path
HOME = Path.home()
sys.path.insert(0, "/home/ruiying021120/ParallelAgents/tasks")
import _db_cache
spec = importlib.util.spec_from_file_location("sdb", "/home/ruiying021120/ParallelAgents/tasks/trend_diagnosis/_sample_db.py")
sdb = importlib.util.module_from_spec(spec); spec.loader.exec_module(sdb)
TASK, SF = "trend_diagnosis", "100"
full = _db_cache.cached_full_db(TASK, SF)

# 1. ensure 0.003 cached
if _db_cache.cached_sample(TASK, SF, "db.sample.duckdb", 0.003, 1000, 50000):
    print("[cache] 0.003 already cached", flush=True)
else:
    print("[build] building + caching 0.003 ...", flush=True)
    built = sdb.build(str(full), sample_ratio=0.003, min_rows=1000, max_rows=50000)
    _db_cache.save_sample(TASK, SF, "db.sample.duckdb", 0.003, 1000, 50000, built)
    for p in (built, built + ".sizes.json"):
        try: os.remove(p)
        except OSError: pass
    print("[build] cached 0.003", flush=True)

# 2. benchmark
trend = (HOME / "td_score/trend.sql").read_text().rstrip().rstrip(";")
samples = [
    ("0.001", _db_cache.sample_cache_path(TASK, SF, "db.sample.duckdb", 0.001, 1000, 50000)),
    ("0.003", _db_cache.sample_cache_path(TASK, SF, "db.sample.duckdb", 0.003, 1000, 50000)),
    ("0.01",  _db_cache.sample_cache_path(TASK, SF, "db.sample.large.duckdb", 0.01, 10000, 500000)),
]
print(f"\n{'ratio':>7} {'sizeMB':>8} {'run1(cold)':>11} {'run2':>7} {'run3':>7} {'min(warm)':>10}", flush=True)
for lab, path in samples:
    path = str(path)
    if not os.path.exists(path):
        print(f"{lab:>7}  MISSING"); continue
    szMB = os.path.getsize(path) / 1e6
    c = duckdb.connect(path)  # read-write (read_only errors on these files); SELECT-only
    ts = []
    for i in range(3):
        t0 = time.perf_counter()
        c.execute(trend).fetchall()
        ts.append(time.perf_counter() - t0)
    c.close()
    print(f"{lab:>7} {szMB:>8.0f} {ts[0]:>10.2f}s {ts[1]:>6.2f}s {ts[2]:>6.2f}s {min(ts):>9.2f}s", flush=True)
