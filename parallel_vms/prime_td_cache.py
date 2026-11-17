#!/usr/bin/env python3
"""Prime the persistent db_cache for trend_diagnosis: full injected DB + the
small (0.001) and large (0.01) samples, so wrap_pool trials reuse them instead
of rebuilding. Idempotent (skips anything already cached).

Run ON a worker:  PRIME_SF=100 python3 parallel_vms/prime_td_cache.py
Cache lands in ~/db_cache/trend_diagnosis/sf<SF>/ .
"""
import os
import sys
import shutil
import importlib.util
from pathlib import Path

import duckdb

REPO = Path("/home/ruiying021120/ParallelAgents")
SF = os.environ.get("PRIME_SF", "100")
TASK = "trend_diagnosis"

sys.path.insert(0, str(REPO / "tasks"))
import _db_cache  # noqa: E402
_spec = importlib.util.spec_from_file_location(
    "sdb", str(REPO / "tasks" / TASK / "_sample_db.py"))
sdb = importlib.util.module_from_spec(_spec); _spec.loader.exec_module(sdb)

# sf100 two-sample keys — MUST match what the worker passes so trials hit cache:
#   small: ratio 0.003, min 1000,  max 50000   (0.001 gave too little support at sf100)
#   large: ratio 0.01,  min 10000, max 500000  (kept; NOT 10x small anymore)
SAMPLES = [
    ("db.sample.large.duckdb", 0.01, 10000, 500000),
    ("db.sample.duckdb", 0.003, 1000, 50000),
]

def main():
    # 1. full injected DB
    cached = _db_cache.cached_full_db(TASK, SF)
    if cached:
        print(f"[prime] full db already cached: {cached}", flush=True)
    else:
        base = REPO / "tpcds" / "databases" / f"base_sf{SF}.duckdb"
        if not base.exists():
            raise FileNotFoundError(f"base db missing: {base}")
        tmp = Path.home() / f"prime_td_sf{SF}.duckdb"
        print(f"[prime] copying {base.name} -> working copy ...", flush=True)
        shutil.copy2(str(base), str(tmp))
        print("[prime] injecting spike via modify_db.sql ...", flush=True)
        con = duckdb.connect(str(tmp))
        con.execute((REPO / "tasks" / TASK / "modify_db.sql").read_text())
        con.close()
        dst = _db_cache.save_full_db(TASK, SF, tmp)
        print(f"[prime] cached full db -> {dst}", flush=True)
        os.remove(str(tmp))
    db = _db_cache.cached_full_db(TASK, SF)

    # 2. samples (large first, matching runner order)
    for out_name, ratio, minr, maxr in SAMPLES:
        if _db_cache.cached_sample(TASK, SF, out_name, ratio, minr, maxr):
            print(f"[prime] sample already cached: {out_name} r{ratio}", flush=True)
            continue
        print(f"[prime] building sample {out_name} ratio={ratio} ...", flush=True)
        built = sdb.build(str(db), sample_ratio=ratio, min_rows=minr, max_rows=maxr)
        dst = _db_cache.save_sample(TASK, SF, out_name, ratio, minr, maxr, built)
        print(f"[prime] cached sample -> {dst}", flush=True)
        for p in (built, built + ".sizes.json"):  # remove the sibling build artifact
            try:
                os.remove(p)
            except OSError:
                pass
    print("[prime] DONE", flush=True)
    # show what's in the cache
    d = _db_cache.cache_dir(TASK, SF)
    for f in sorted(d.iterdir()):
        print(f"   {f.stat().st_size:>14,}  {f.name}", flush=True)

if __name__ == "__main__":
    main()
