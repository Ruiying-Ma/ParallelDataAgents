#!/usr/bin/env python3
"""Build + cache the 0.003 small sample for trend_diagnosis sf100 (if missing).

Uses the cached full db + the CURRENT _sample_db.py. Cache key matches what the
wrap_pool trial looks for: db.sample.duckdb__r0.003_min1000_max50000.
Build-only (no scoring/benchmark). Run on a worker with the repo present.
"""
import os, sys, time, importlib.util
sys.path.insert(0, "/home/ruiying021120/ParallelAgents/tasks")
import _db_cache
spec = importlib.util.spec_from_file_location(
    "sdb", "/home/ruiying021120/ParallelAgents/tasks/trend_diagnosis/_sample_db.py")
sdb = importlib.util.module_from_spec(spec); spec.loader.exec_module(sdb)

TASK, SF, RATIO, MN, MX = "trend_diagnosis", "100", 0.003, 1000, 50000
host = os.uname().nodename
if _db_cache.cached_sample(TASK, SF, "db.sample.duckdb", RATIO, MN, MX):
    print(f"[{host}] 0.003 ALREADY cached — nothing to do", flush=True)
    sys.exit(0)
full = _db_cache.cached_full_db(TASK, SF)
print(f"[{host}] building 0.003 from full db {full} ...", flush=True)
t0 = time.time()
built = sdb.build(str(full), sample_ratio=RATIO, min_rows=MN, max_rows=MX)
_db_cache.save_sample(TASK, SF, "db.sample.duckdb", RATIO, MN, MX, built)
for p in (built, built + ".sizes.json"):
    try: os.remove(p)
    except OSError: pass
sz = _db_cache.sample_cache_path(TASK, SF, "db.sample.duckdb", RATIO, MN, MX)
print(f"[{host}] cached 0.003 in {time.time()-t0:.0f}s -> {sz} "
      f"({os.path.getsize(sz)/1e6:.0f} MB)", flush=True)
