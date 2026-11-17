"""Setting 1c — regular in-memory table + fused UNION-ALL chunks of BATCH_SIZE,
SEQUENTIAL. Fills the last cell of the matrix:

              | fused UNION-ALL x8      | individual
  TEMP        | setting1  (214 s)       | setting2c (436 s)
  regular mem | setting1c (THIS)        | setting1b (2.46 s) / setting2 pool (1.76 s)

  setting1c vs setting1b -> the fusion effect on a REGULAR (stats-carrying) table
  setting1c vs setting1  -> the table-type effect under identical fused execution

Same materialization as setting 2 / 1b (regular in-memory), same fused-batch
execution as setting 1. Writes results/setting1c.json.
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

    # ---- SAME materialization as setting 2 / 1b (regular in-memory table) ----
    t = time.perf_counter()
    db.execute("CREATE TABLE memory.habitual_returner_labels AS "
               "SELECT * FROM s.habitual_returner_labels")
    name = common.cte_terminal_name(prefix)
    qprefix = common.qualify_base_tables(prefix)
    db.execute(f'CREATE TABLE memory."{name}" AS ({qprefix}\nSELECT * FROM "{name}")')
    mat_time = time.perf_counter() - t
    prefix_rows = db.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
    print(f"[setting1c] materialized prefix REGULAR (in-memory) table '{name}': "
          f"{prefix_rows:,} rows in {mat_time:.3f}s")

    # ---- run parts in fused UNION-ALL chunks of BATCH_SIZE, sequentially ----
    # eff = "" : the parts reference the regular in-memory `name` table directly
    # (no CTE prefix to prepend), exactly like setting 1 does after materializing.
    indexed = list(enumerate(parts))
    chunks = [indexed[i:i + common.BATCH_SIZE] for i in range(0, len(indexed), common.BATCH_SIZE)]
    batches = []
    t_loop = time.perf_counter()
    for bi, chunk in enumerate(chunks):
        wrapped = [_sample._wrap(idx, part) for idx, part in chunk]
        sql = _sample._SEPARATOR.join(wrapped)
        t0 = time.perf_counter()
        db.execute(sql).df()
        dur = time.perf_counter() - t0
        batches.append({"batch": bi, "n_queries": len(chunk),
                        "seconds": round(dur, 4),
                        "ms_per_query": round(dur / len(chunk) * 1000, 1)})
        if bi % 10 == 0 or bi == len(chunks) - 1:
            print(f"[setting1c] batch {bi+1}/{len(chunks)}  {dur:.3f}s  "
                  f"({dur/len(chunk)*1000:.0f} ms/q)", flush=True)
    loop_time = time.perf_counter() - t_loop

    out = {
        "setting": "regular_batched_union_all",
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "batch_size": common.BATCH_SIZE,
        "n_parts": len(parts), "n_batches": len(chunks), "prefix_rows": prefix_rows,
        "materialize_seconds": round(mat_time, 4),
        "loop_seconds": round(loop_time, 4),
        "total_seconds": round(mat_time + loop_time, 4),
        "batches": batches,
    }
    (common.HERE / "results" / "setting1c.json").write_text(json.dumps(out, indent=2))
    print(f"\n[setting1c] DONE  materialize={mat_time:.2f}s  loop={loop_time:.2f}s  "
          f"total={mat_time+loop_time:.2f}s  -> results/setting1c.json")


if __name__ == "__main__":
    main()
