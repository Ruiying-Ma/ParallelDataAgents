"""Sweep the pool's worker count for setting 2 (regular in-memory table).

Materialize the prefix ONCE, then run all 732 parts via ThreadPoolExecutor at
each worker level (1, 2, 4, 8, 16), 3 reps each, on the SAME instance with fixed
memory_limit/threads (= common.*). Reports min/median loop time per level.

Writes results/setting2_workers.json.
"""
from __future__ import annotations
import json, threading, time
from concurrent.futures import ThreadPoolExecutor
import duckdb
import common

W = common.load_wrap()
_sample = W["_sample"]
LEVELS = [1, 2, 4, 8, 16]
REPS = 3
_tl = threading.local()


def main():
    prefix, parts, meta = common.load_captured()
    db = duckdb.connect(":memory:", config={
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "temp_directory": common.TEMP_DIR, "max_temp_directory_size": "20GB",
    })
    db.execute(f"ATTACH '{common.SAMPLE_DB}' AS s (READ_ONLY)")
    t = time.perf_counter()
    db.execute("CREATE TABLE memory.habitual_returner_labels AS "
               "SELECT * FROM s.habitual_returner_labels")
    name = common.cte_terminal_name(prefix)
    qprefix = common.qualify_base_tables(prefix)
    db.execute(f'CREATE TABLE memory."{name}" AS ({qprefix}\nSELECT * FROM "{name}")')
    mat_time = time.perf_counter() - t
    print(f"[sweep] prefix regular in-memory '{name}' materialized in {mat_time:.3f}s "
          f"| threads={common.THREADS} memory_limit={common.MEMORY_LIMIT}", flush=True)

    items = list(enumerate(parts))

    def run_one(item):
        idx, part = item
        if not hasattr(_tl, "cur"):
            _tl.cur = db.cursor()
        _tl.cur.execute(_sample._wrap(idx, part)).df()

    # warm the buffer pool once (untimed)
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(run_one, items))

    out = {"memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
           "n_parts": len(parts), "materialize_seconds": round(mat_time, 4), "levels": {}}
    print(f"\n{'workers':>7}  {'reps (s)':>26}  {'min':>7}  {'median':>7}")
    for w in LEVELS:
        reps = []
        for _ in range(REPS):
            t0 = time.perf_counter()
            with ThreadPoolExecutor(max_workers=w) as pool:
                list(pool.map(run_one, items))
            reps.append(time.perf_counter() - t0)
        mn = min(reps); md = sorted(reps)[len(reps) // 2]
        out["levels"][w] = {"reps": [round(x, 4) for x in reps], "min": round(mn, 4), "median": round(md, 4)}
        print(f"{w:>7}  {str([round(x,3) for x in reps]):>26}  {mn:>6.3f}s  {md:>6.3f}s", flush=True)

    (common.HERE / "results" / "setting2_workers.json").write_text(json.dumps(out, indent=2))
    best = min(out["levels"], key=lambda w: out["levels"][w]["min"])
    print(f"\n[sweep] best worker count by min loop: {best} "
          f"({out['levels'][best]['min']}s)  -> results/setting2_workers.json")


if __name__ == "__main__":
    main()
