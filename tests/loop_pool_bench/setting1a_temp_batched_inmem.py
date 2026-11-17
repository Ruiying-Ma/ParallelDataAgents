"""Setting 1a — the missing control: TEMP `name` but with the SAME connection
setup as the regular settings (:memory: main + attached sample), fused UNION-ALL
x8, sequential. Identical to setting1c EXCEPT `name` is a TEMP table instead of a
regular table.

Disentangles two things setting1 vs setting1c confounded:
  setting1a vs setting1c -> TEMP vs REGULAR   (same :memory:+attach setup, fused)
  setting1a vs setting1  -> :memory:+attach vs sample-as-main   (same TEMP, fused)

Writes results/setting1a.json.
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

    # ---- SAME setup as setting1c, but `name` is a TEMP table ----
    t = time.perf_counter()
    db.execute("CREATE TABLE memory.habitual_returner_labels AS "
               "SELECT * FROM s.habitual_returner_labels")
    name = common.cte_terminal_name(prefix)
    qprefix = common.qualify_base_tables(prefix)            # base -> s.<table>
    db.execute(f'CREATE TEMP TABLE "{name}" AS ({qprefix}\nSELECT * FROM "{name}")')
    mat_time = time.perf_counter() - t
    prefix_rows = db.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
    print(f"[setting1a] materialized prefix TEMP table '{name}' (:memory:+attach): "
          f"{prefix_rows:,} rows in {mat_time:.3f}s")

    # ---- run parts in fused UNION-ALL chunks of BATCH_SIZE, sequentially ----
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
            print(f"[setting1a] batch {bi+1}/{len(chunks)}  {dur:.3f}s  "
                  f"({dur/len(chunk)*1000:.0f} ms/q)", flush=True)
    loop_time = time.perf_counter() - t_loop

    out = {
        "setting": "temp_batched_union_all_inmem",
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "batch_size": common.BATCH_SIZE,
        "n_parts": len(parts), "n_batches": len(chunks), "prefix_rows": prefix_rows,
        "materialize_seconds": round(mat_time, 4),
        "loop_seconds": round(loop_time, 4),
        "total_seconds": round(mat_time + loop_time, 4),
        "batches": batches,
    }
    (common.HERE / "results" / "setting1a.json").write_text(json.dumps(out, indent=2))
    print(f"\n[setting1a] DONE  materialize={mat_time:.2f}s  loop={loop_time:.2f}s  "
          f"total={mat_time+loop_time:.2f}s  -> results/setting1a.json")


if __name__ == "__main__":
    main()
