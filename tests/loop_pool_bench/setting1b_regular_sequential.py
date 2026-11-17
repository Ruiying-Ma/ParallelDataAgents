"""Setting 1b — control to isolate the pool: regular in-memory table + SEQUENTIAL
individual queries (no fusion, no pool). Same materialization as setting 2.

  setting1b vs setting2 -> pure POOL effect (same table, same individual queries,
                           sequential vs 8 workers)
  setting1  vs setting1b -> the TEMP+fused-UNION-ALL vs regular+individual effect

Writes results/setting1b.json.
"""
from __future__ import annotations
import json, time
import duckdb
import common

W = common.load_wrap()
_sample = W["_sample"]


def main():
    prefix, parts, meta = common.load_captured()
    db = duckdb.connect(":memory:", config={
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "temp_directory": common.TEMP_DIR, "max_temp_directory_size": "20GB",
    })
    db.execute(f"ATTACH '{common.SAMPLE_DB}' AS s (READ_ONLY)")

    # ---- SAME materialization as setting 2 (regular in-memory table) ----
    t = time.perf_counter()
    db.execute("CREATE TABLE memory.habitual_returner_labels AS "
               "SELECT * FROM s.habitual_returner_labels")
    name = common.cte_terminal_name(prefix)
    qprefix = common.qualify_base_tables(prefix)
    db.execute(f'CREATE TABLE memory."{name}" AS ({qprefix}\nSELECT * FROM "{name}")')
    mat_time = time.perf_counter() - t
    prefix_rows = db.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
    print(f"[setting1b] materialized prefix REGULAR (in-memory) table '{name}': "
          f"{prefix_rows:,} rows in {mat_time:.3f}s")

    # ---- run parts ONE AT A TIME, sequentially (no fusion, no pool) ----
    durs = []
    t_loop = time.perf_counter()
    for idx, part in enumerate(parts):
        t0 = time.perf_counter()
        db.execute(_sample._wrap(idx, part)).df()
        durs.append(time.perf_counter() - t0)
    loop_time = time.perf_counter() - t_loop

    slow = sorted(range(len(durs)), key=lambda i: -durs[i])[:6]
    out = {
        "setting": "regular_sequential",
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "n_parts": len(parts), "prefix_rows": prefix_rows,
        "materialize_seconds": round(mat_time, 4),
        "loop_seconds": round(loop_time, 4),
        "total_seconds": round(mat_time + loop_time, 4),
        "sum_query_seconds": round(sum(durs), 4),
        "slowest_queries_ms": [{"query_idx": i, "ms": round(durs[i] * 1000, 1)} for i in slow],
    }
    (common.HERE / "results" / "setting1b.json").write_text(json.dumps(out, indent=2))
    print(f"\n[setting1b] DONE  materialize={mat_time:.2f}s  loop={loop_time:.2f}s  "
          f"total={mat_time+loop_time:.2f}s  -> results/setting1b.json")


if __name__ == "__main__":
    main()
