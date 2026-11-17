#!/usr/bin/env python3
"""Build + cache the 0.05 LARGE-tier entity-sample for trend_diagnosis sf100 (if missing).

Same path as the cached samples used by the codex trials (_sample_db.py entity
sampling), NOT the back-projected DBs. Cache key: db.sample.large.duckdb__r0.05_min10000_max500000.
"""
import os, sys, time, importlib.util
sys.path.insert(0, "/home/ruiying021120/ParallelAgents/tasks")
import _db_cache
spec = importlib.util.spec_from_file_location(
    "sdb", "/home/ruiying021120/ParallelAgents/tasks/trend_diagnosis/_sample_db.py")
sdb = importlib.util.module_from_spec(spec); spec.loader.exec_module(sdb)

TASK, SF, RATIO, MN, MX = "trend_diagnosis", "100", 0.05, 10000, 500000
OUT = "db.sample.large.duckdb"
host = os.uname().nodename
if _db_cache.cached_sample(TASK, SF, OUT, RATIO, MN, MX):
    print(f"[{host}] 0.05 large ALREADY cached — nothing to do", flush=True); sys.exit(0)
full = _db_cache.cached_full_db(TASK, SF)
print(f"[{host}] building 0.05 large-tier sample from {full} ...", flush=True)
t0 = time.time()
built = sdb.build(str(full), sample_ratio=RATIO, min_rows=MN, max_rows=MX)
_db_cache.save_sample(TASK, SF, OUT, RATIO, MN, MX, built)
for p in (built, built + ".sizes.json"):
    try: os.remove(p)
    except OSError: pass
sz = _db_cache.sample_cache_path(TASK, SF, OUT, RATIO, MN, MX)
print(f"[{host}] cached 0.05 large in {time.time()-t0:.0f}s -> {sz} "
      f"({os.path.getsize(sz)/1e6:.0f} MB)", flush=True)
