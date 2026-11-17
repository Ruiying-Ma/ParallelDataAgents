#!/usr/bin/env python3
"""Ensure the 0.001 small sample is cached (build+save if missing) and remove the
now-orphaned 0.003 small sample. Keeps full db + 0.01 large. Run on a worker."""
import os, sys, importlib.util
from pathlib import Path
sys.path.insert(0, "/home/ruiying021120/ParallelAgents/tasks")
import _db_cache
spec = importlib.util.spec_from_file_location("sdb", "/home/ruiying021120/ParallelAgents/tasks/trend_diagnosis/_sample_db.py")
sdb = importlib.util.module_from_spec(spec); spec.loader.exec_module(sdb)
TASK, SF = "trend_diagnosis", "100"
fulldb = _db_cache.cached_full_db(TASK, SF)

# 1. ensure 0.001 cached
if _db_cache.cached_sample(TASK, SF, "db.sample.duckdb", 0.001, 1000, 50000):
    print("[ok] 0.001 already cached", flush=True)
else:
    print("[build] building 0.001 small sample ...", flush=True)
    built = sdb.build(str(fulldb), sample_ratio=0.001, min_rows=1000, max_rows=50000)
    _db_cache.save_sample(TASK, SF, "db.sample.duckdb", 0.001, 1000, 50000, built)
    for p in (built, built + ".sizes.json"):
        try: os.remove(p)
        except OSError: pass
    print("[build] cached 0.001", flush=True)

# 2. remove orphaned 0.003
p = _db_cache.sample_cache_path(TASK, SF, "db.sample.duckdb", 0.003, 1000, 50000)
for f in (str(p), str(p) + ".sizes.json"):
    if os.path.exists(f):
        os.remove(f); print(f"[rm] removed orphan {os.path.basename(f)}", flush=True)

# 3. final listing
d = _db_cache.cache_dir(TASK, SF)
print("[cache] final contents:", flush=True)
for f in sorted(d.iterdir()):
    if f.name.endswith(".sizes.json"): continue
    print(f"   {f.stat().st_size:>14,}  {f.name}", flush=True)
