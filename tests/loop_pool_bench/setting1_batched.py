"""Setting 1 — baseline: UNION-ALL batches, sequential (the current runtime path).

- one connection to the small sample; memory_limit/threads = common.*
- materialize the captured prefix as a TEMP table (runtime's materialize_prefix)
- run the captured parts in fused UNION-ALL chunks of BATCH_SIZE, one after another
  (exactly what _sample._run_batches does), timing each batch.

Writes results/setting1.json: materialize time, per-batch times, total loop time.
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

    # ---- materialize prefix as a TEMP table (runtime path) ----
    t = time.perf_counter()
    eff, name = _materialize.materialize_prefix(con, prefix)
    mat_time = time.perf_counter() - t
    prefix_rows = con.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
    print(f"[setting1] materialized prefix TEMP table '{name}': "
          f"{prefix_rows:,} rows in {mat_time:.3f}s")

    # ---- run parts in fused UNION-ALL chunks of BATCH_SIZE, sequentially ----
    indexed = list(enumerate(parts))
    chunks = [indexed[i:i + common.BATCH_SIZE] for i in range(0, len(indexed), common.BATCH_SIZE)]
    batches = []
    t_loop = time.perf_counter()
    for bi, chunk in enumerate(chunks):
        wrapped = [_sample._wrap(idx, part) for idx, part in chunk]
        sql = eff + _sample._SEPARATOR.join(wrapped)
        t0 = time.perf_counter()
        con.execute(sql).df()
        dur = time.perf_counter() - t0
        batches.append({"batch": bi, "n_queries": len(chunk),
                        "seconds": round(dur, 4),
                        "ms_per_query": round(dur / len(chunk) * 1000, 1)})
        if bi % 10 == 0 or bi == len(chunks) - 1:
            print(f"[setting1] batch {bi+1}/{len(chunks)}  {dur:.3f}s  "
                  f"({dur/len(chunk)*1000:.0f} ms/q)", flush=True)
    loop_time = time.perf_counter() - t_loop

    out = {
        "setting": "batched_union_all",
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "batch_size": common.BATCH_SIZE,
        "n_parts": len(parts), "n_batches": len(chunks), "prefix_rows": prefix_rows,
        "materialize_seconds": round(mat_time, 4),
        "loop_seconds": round(loop_time, 4),
        "total_seconds": round(mat_time + loop_time, 4),
        "batches": batches,
    }
    (common.HERE / "results" / "setting1.json").write_text(json.dumps(out, indent=2))
    print(f"\n[setting1] DONE  materialize={mat_time:.2f}s  loop={loop_time:.2f}s  "
          f"total={mat_time+loop_time:.2f}s  -> results/setting1.json")


if __name__ == "__main__":
    main()
