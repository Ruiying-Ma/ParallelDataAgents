"""Setting 2c — TEMP table + INDIVIDUAL queries, sequential. Splits the 87x
(setting1 -> setting1b) into its two bundled causes:

  setting1  (TEMP + fused UNION-ALL) vs 2c (TEMP + individual)   -> FUSED vs INDIVIDUAL
  2c (TEMP + individual)      vs setting1b (regular + individual) -> TEMP vs REGULAR

Same TEMP materialization + connection as setting1; only the loop differs
(one query at a time instead of fused chunks of 8). Writes results/setting2c.json.
"""
from __future__ import annotations
import json, time
import duckdb
import common

W = common.load_wrap()
_materialize, _sample = W["_materialize"], W["_sample"]


def main():
    prefix, parts, meta = common.load_captured()
    con = duckdb.connect(common.SAMPLE_DB, read_only=True, config={
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "temp_directory": common.TEMP_DIR, "max_temp_directory_size": "20GB",
    })

    # ---- SAME TEMP materialization as setting1 ----
    t = time.perf_counter()
    eff, name = _materialize.materialize_prefix(con, prefix)
    mat_time = time.perf_counter() - t
    prefix_rows = con.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
    print(f"[setting2c] materialized prefix TEMP table '{name}': "
          f"{prefix_rows:,} rows in {mat_time:.3f}s")

    # ---- run parts ONE AT A TIME (no fusion), sequentially ----
    durs = []
    t_loop = time.perf_counter()
    for idx, part in enumerate(parts):
        t0 = time.perf_counter()
        con.execute(eff + _sample._wrap(idx, part)).df()
        durs.append(time.perf_counter() - t0)
    loop_time = time.perf_counter() - t_loop

    slow = sorted(range(len(durs)), key=lambda i: -durs[i])[:6]
    out = {
        "setting": "temp_individual",
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "n_parts": len(parts), "prefix_rows": prefix_rows,
        "materialize_seconds": round(mat_time, 4),
        "loop_seconds": round(loop_time, 4),
        "total_seconds": round(mat_time + loop_time, 4),
        "sum_query_seconds": round(sum(durs), 4),
        "slowest_queries_ms": [{"query_idx": i, "ms": round(durs[i] * 1000, 1)} for i in slow],
    }
    (common.HERE / "results" / "setting2c.json").write_text(json.dumps(out, indent=2))
    print(f"\n[setting2c] DONE  materialize={mat_time:.2f}s  loop={loop_time:.2f}s  "
          f"total={mat_time+loop_time:.2f}s  -> results/setting2c.json")


if __name__ == "__main__":
    main()
