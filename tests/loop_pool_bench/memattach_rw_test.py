"""Your setting2 variant, but with the sample opened READ-WRITE (a RO conn can't
host a writable :memory:). Two arms on the SAME rw connection, both materializing
from the sample's BARE main tables — differing only in WHERE `name` lands:

  V_mem  ATTACH ':memory:' AS scratch; CREATE TABLE scratch.name AS (<prefix>)
         -> name in an attached in-memory db; parts use scratch.name
  V_main CREATE OR REPLACE TABLE name AS (<prefix>)   (= Path A)
         -> name in the sample's own main; parts use bare name

If V_mem is fast but V_main slow -> the *name location* governs the plan, and your
variant works (no scratch file, no s.-qualify). If both slow -> the *materialization
source* (bare-from-main) is what's slow, and only the s.-qualified-attach path
(setting2 / Path B) is fast.

Usage: python memattach_rw_test.py [sample_db]   (default: db.duckdb, opened rw)
"""
from __future__ import annotations
import duckdb, re, time, threading, sys
from concurrent.futures import ThreadPoolExecutor
import common

SAMPLE = sys.argv[1] if len(sys.argv) > 1 else common.SAMPLE_DB
prefix, parts, _ = common.load_captured()
NAME = common.cte_terminal_name(prefix)
CFG = {"threads": common.THREADS, "memory_limit": common.MEMORY_LIMIT}


def wrap(i, p):
    return f"SELECT {i} AS __qidx, _dl.* FROM (\n{p}\n) AS _dl"


def qual(sql, alias):  # FROM/JOIN name -> FROM/JOIN alias.name (string-literal safe)
    return re.sub(rf'(\b(?:FROM|JOIN)\s+){NAME}\b', rf'\1{alias}.{NAME}', sql)


_tl = threading.local()


def run(conn, transform):
    items = list(enumerate(parts))
    def one(it):
        if not hasattr(_tl, "c"):
            _tl.c = conn.cursor()
        _tl.c.execute(transform(wrap(*it))).fetchall()
    with ThreadPoolExecutor(max_workers=8) as ex:  # warm
        list(ex.map(one, items))
    t = time.perf_counter()
    with ThreadPoolExecutor(max_workers=8) as ex:
        list(ex.map(one, items))
    return (time.perf_counter() - t) / len(items) * 1000


def main():
    print(f"[memattach_rw] sample={SAMPLE} (opened READ-WRITE) parts={len(parts)}")
    conn = duckdb.connect(SAMPLE, config=CFG)          # read-write

    # ---- V_mem: name in an attached :memory: ----
    conn.execute("ATTACH ':memory:' AS scratch")
    t = time.perf_counter()
    conn.execute(f'CREATE TABLE scratch."{NAME}" AS ({prefix.rstrip().rstrip(";")}\nSELECT * FROM "{NAME}")')
    mat_mem = time.perf_counter() - t
    plan_mem = "\n".join(r[1] for r in conn.execute("EXPLAIN " + qual(wrap(0, parts[0]), "scratch")).fetchall())
    d_mem = run(conn, lambda s: qual(s, "scratch"))
    print(f"  V_mem  name in attached :memory:  : {d_mem:7.1f} ms/part  (mat {mat_mem:.2f}s)")

    # ---- V_main: name in the sample's own main (= Path A) ----
    t = time.perf_counter()
    conn.execute(f'CREATE OR REPLACE TABLE "{NAME}" AS ({prefix.rstrip().rstrip(";")}\nSELECT * FROM "{NAME}")')
    mat_main = time.perf_counter() - t
    d_main = run(conn, lambda s: s)                    # bare name -> main
    print(f"  V_main name in sample main (PathA): {d_main:7.1f} ms/part  (mat {mat_main:.2f}s)")
    conn.close()

    print("\n-- V_mem plan (part0) --")
    for l in plan_mem.splitlines():
        if any(k in l for k in ("JOIN", "SEQ_SCAN", "Table:", "Rows")):
            print("   " + l[:72])


if __name__ == "__main__":
    main()
