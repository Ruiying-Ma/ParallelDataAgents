"""Persist the prefix to disk, ATTACH it (no read/materialize), run the 732-query loop
directly over the attached prefix. Two formats (native / parquet), cache cleared before
attach+loop. Compares (attach + loop) vs setting1's e2e (~214 s).

Steps timed:  C = build prefix in memory ; W = persist to disk ; A = attach/open ;
              loop = run 732 parts (fused UNION-ALL chunks of 8, like setting1).
Loop reads the prefix bare via search_path (native ATTACH, or a read_parquet view).
Base opened READ-ONLY (untouched). Usage: python setting5... <sample_db_path>
"""
from __future__ import annotations
import os, sys, time, duckdb, common
W = common.load_wrap(); _sample = W["_sample"]
prefix, parts, meta = common.load_captured()
NAME = common.cte_terminal_name(prefix)
SAMPLE = sys.argv[1] if len(sys.argv) > 1 else common.SAMPLE_DB
NAT = "/tmp/pfx.duckdb"; PQ = "/tmp/pfx.parquet"
def drop(): os.system("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null 2>&1")
def con():
    c = duckdb.connect(SAMPLE, read_only=True)
    c.execute(f"PRAGMA threads={common.THREADS}"); c.execute(f"PRAGMA memory_limit='{common.MEMORY_LIMIT}'")
    return c

def run(fmt):
    # ---- session 1: build prefix in memory, persist ----
    drop(); c = con(); c.execute("ATTACH ':memory:' AS s (READ_WRITE)")
    t = time.perf_counter(); c.execute(f'CREATE TABLE s."{NAME}" AS ({prefix}\nSELECT * FROM "{NAME}")'); C = time.perf_counter() - t
    rows = c.execute(f'SELECT count(*) FROM s."{NAME}"').fetchone()[0]
    if fmt == "native":
        if os.path.exists(NAT): os.remove(NAT)
        t = time.perf_counter(); c.execute(f"ATTACH '{NAT}' AS w (READ_WRITE)"); c.execute(f'CREATE TABLE w."{NAME}" AS SELECT * FROM s."{NAME}"'); c.execute("CHECKPOINT w"); c.execute("DETACH w"); Wt = time.perf_counter() - t
        sz = os.path.getsize(NAT) / 1024**2
    else:
        if os.path.exists(PQ): os.remove(PQ)
        t = time.perf_counter(); c.execute(f"COPY s.\"{NAME}\" TO '{PQ}' (FORMAT parquet)"); Wt = time.perf_counter() - t
        sz = os.path.getsize(PQ) / 1024**2
    c.close()
    # ---- session 2: COLD attach + loop ----
    drop(); c = con()
    basedb = c.execute("SELECT current_database()").fetchone()[0]
    if fmt == "native":
        t = time.perf_counter(); c.execute(f"ATTACH '{NAT}' AS pfx (READ_ONLY)"); A = time.perf_counter() - t
        c.execute(f"SET search_path='pfx,{basedb}'")
    else:
        c.execute("ATTACH ':memory:' AS v (READ_WRITE)")
        t = time.perf_counter(); c.execute(f"CREATE VIEW v.\"{NAME}\" AS SELECT * FROM read_parquet('{PQ}')"); A = time.perf_counter() - t
        c.execute(f"SET search_path='v,{basedb}'")
    # loop: fused UNION-ALL chunks of BATCH_SIZE (setting1 style)
    BS = common.BATCH_SIZE; total_rows = 0
    t = time.perf_counter()
    for i in range(0, len(parts), BS):
        chunk = parts[i:i+BS]
        sql = _sample._SEPARATOR.join(_sample._wrap(i+j, p) for j, p in enumerate(chunk))
        total_rows += len(c.execute(sql).df())
    loop = time.perf_counter() - t
    c.close()
    print(f"[{fmt}] rows={rows:,} file={sz:.0f}MB | C={C:.2f}s W={Wt:.2f}s attach={A:.3f}s loop={loop:.2f}s "
          f"| attach+loop={A+loop:.2f}s  W+attach+loop={Wt+A+loop:.2f}s  total_result_rows={total_rows}", flush=True)

for fmt in ("native", "parquet"):
    run(fmt)
