"""Setting 2b — build the prefix table in a COPY of the sample via a READ-WRITE
connection (BARE prefix -> correct data, no qualify_base_tables), close it, then
loop the queries on a READ-ONLY connection. First 100 parts.

This is your proposed variant: no :memory:, no s.-qualifying. The sample copy is
the connection's main, so base tables are bare (correct). Verifies correctness
(part[0] must be non-empty) and times the loop.
"""
from __future__ import annotations
import time, threading, shutil, os
from concurrent.futures import ThreadPoolExecutor
import duckdb
import common

W = common.load_wrap()
_sample = W["_sample"]
_tl = threading.local()


def main():
    prefix, parts, meta = common.load_captured()
    # parts = parts[:100]
    name = common.cte_terminal_name(prefix)
    COPY = "db_rw.duckdb"
    if os.path.exists(COPY):
        os.remove(COPY)
    shutil.copy2(common.SAMPLE_DB, COPY)
    os.chmod(COPY, 0o644)

    # 1) rw conn on the COPY: materialize a REGULAR `name` from the BARE prefix
    rw = duckdb.connect(COPY, config={
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "temp_directory": common.TEMP_DIR, "max_temp_directory_size": "20GB"})
    t = time.perf_counter()
    rw.execute(f'CREATE OR REPLACE TABLE "{name}" AS ({prefix.rstrip().rstrip(";")}\nSELECT * FROM "{name}")')
    mat = time.perf_counter() - t
    rows = rw.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
    rw.close()
    print(f"[2b] rw-materialized REGULAR '{name}' in the copy: {rows:,} rows in {mat:.2f}s", flush=True)

    # 2) ro conn on the COPY: verify correctness, then loop first 100 via pool@8
    ro = duckdb.connect(COPY, read_only=True, config={
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS})
    res0 = ro.execute(parts[0]).fetchall()
    print(f"[2b] CORRECTNESS  part[0] = {res0}", flush=True)
    print(f"     (correct is non-empty, matched=1997; empty (matched=0) = wrong)", flush=True)

    items = list(enumerate(parts))
    def one(it):
        if not hasattr(_tl, "c"):
            _tl.c = ro.cursor()
        _tl.c.execute(_sample._wrap(*it)).df()
    t = time.perf_counter()
    with ThreadPoolExecutor(max_workers=common.BATCH_SIZE) as ex:
        list(ex.map(one, items))
    loop = time.perf_counter() - t
    print(f"[2b] loop (ro conn, pool@8, {len(parts)} parts): {loop:.2f}s "
          f"({loop/len(parts)*1000:.1f} ms/part)  -> extrapolate 732 ~ {loop/len(parts)*732:.0f}s", flush=True)
    ro.close()
    os.remove(COPY)


if __name__ == "__main__":
    main()
