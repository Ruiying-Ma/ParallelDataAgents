"""Test the 'attach :memory: to the sample connection' variant on ONE sample.

conn IS the sample (main, read_only=True — exactly the agent's connection). We
ATTACH ':memory:' AS scratch and materialize the prefix as scratch.name, reading
the sample's BARE base tables from main. Then run the parts on the SAME conn,
rewriting `FROM/JOIN name` -> `sc? scratch.name` (base tables stay bare = main).

If loop ms/part matches setting2 (~1.9), this variant solves the wrap loop's
sample pass with: agent conn untouched, no 2nd connection, no scratch file, and
no s.-qualifying of the prefix.

Usage: python memattach_test.py [sample_db]   (default: db.duckdb)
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


def qualify_name(sql):  # FROM/JOIN name -> FROM/JOIN scratch.name (string-literal safe)
    return re.sub(rf'(\b(?:FROM|JOIN)\s+){NAME}\b', rf'\1scratch.{NAME}', sql)


_tl = threading.local()


def main():
    print(f"[memattach] sample={SAMPLE} parts={len(parts)}")
    conn = duckdb.connect(SAMPLE, read_only=True, config=CFG)   # the agent's connection
    conn.execute("ATTACH ':memory:' AS scratch")

    # materialize the prefix as scratch.name; prefix's bare base tables resolve to
    # main (the sample's real tables). The inner CTE `name` shadows, so this is
    # just "compute the terminal CTE and store it in scratch".
    t = time.perf_counter()
    conn.execute(f'CREATE TABLE scratch."{NAME}" AS ({prefix.rstrip().rstrip(";")}\nSELECT * FROM "{NAME}")')
    mat = time.perf_counter() - t
    nrows = conn.execute(f'SELECT count(*) FROM scratch."{NAME}"').fetchone()[0]
    print(f"  materialize scratch.{NAME}: {nrows:,} rows in {mat:.3f}s")

    plan = "\n".join(r[1] for r in conn.execute("EXPLAIN " + qualify_name(wrap(0, parts[0]))).fetchall())

    items = list(enumerate(parts))
    def one(it):
        if not hasattr(_tl, "c"):
            _tl.c = conn.cursor()
        _tl.c.execute(qualify_name(wrap(*it))).fetchall()
    with ThreadPoolExecutor(max_workers=8) as ex:  # warm
        list(ex.map(one, items))
    t = time.perf_counter()
    with ThreadPoolExecutor(max_workers=8) as ex:
        list(ex.map(one, items))
    loop = time.perf_counter() - t
    print(f"  loop (pool@8, 732): {loop:.3f}s  ({loop/len(parts)*1000:.1f} ms/part)")
    conn.close()

    print("\n-- plan (part0): filtered SEQ_SCANs on scratch.name => fast filter-then-join --")
    for l in plan.splitlines():
        if any(k in l for k in ("JOIN", "SEQ_SCAN", "Table:", "Rows")):
            print("   " + l[:72])


if __name__ == "__main__":
    main()
