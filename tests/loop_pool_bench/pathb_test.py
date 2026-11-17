"""Verify the agent-conn-preserving design (Path B) on ONE sample.

Path B: a separate READ-WRITE connection materializes `name` into a SCRATCH FILE
(reading the sample via ATTACH … READ_ONLY), closes; then the *agent's* read-only
connection ATTACHes that scratch file read-only and runs the parts (name ->
scratch.name; base tables stay bare on the sample = the conn's main). The agent
connection is never closed.

Also runs Path A (bare-materialize a regular `name` on a rw copy of the sample,
execute read-only) for comparison. Prints ms/part + a one-part plan so we can see
whether the scratch-attached `name` still gets filter-then-join.

Usage: python pathb_test.py [sample_db]   (default: db.duckdb)
"""
from __future__ import annotations
import duckdb, re, time, threading, sys, os, shutil
from concurrent.futures import ThreadPoolExecutor
import common

SAMPLE = sys.argv[1] if len(sys.argv) > 1 else common.SAMPLE_DB
prefix, parts, _ = common.load_captured()
NAME = common.cte_terminal_name(prefix)
CFG = {"threads": common.THREADS, "memory_limit": common.MEMORY_LIMIT}


def wrap(i, p):
    return f"SELECT {i} AS __qidx, _dl.* FROM (\n{p}\n) AS _dl"


def qualify_name(sql, alias):
    # rewrite table refs `FROM name` / `JOIN name` -> `FROM alias.name` (anchored,
    # so string literals containing 'name' are untouched)
    return re.sub(rf'(\b(?:FROM|JOIN)\s+){NAME}\b', rf'\1{alias}.{NAME}', sql)


_tl = threading.local()


def run(conn, transform=lambda s: s, n=None):
    items = list(enumerate(parts if n is None else parts[:n]))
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
    print(f"[pathb] sample={SAMPLE} parts={len(parts)}")

    # ---------- Path B ----------
    scratch = "/tmp/pathb_scratch.duckdb"
    if os.path.exists(scratch):
        os.remove(scratch)
    rw = duckdb.connect(scratch, config=CFG)
    rw.execute(f"ATTACH '{SAMPLE}' AS s (READ_ONLY)")
    qprefix = common.qualify_base_tables(prefix)          # base -> s.<table>
    rw.execute(f'CREATE TABLE "{NAME}" AS ({qprefix}\nSELECT * FROM "{NAME}")')
    nrows = rw.execute(f'SELECT count(*) FROM "{NAME}"').fetchone()[0]
    rw.close()

    agent = duckdb.connect(SAMPLE, read_only=True, config=CFG)   # the agent's conn (untouched otherwise)
    agent.execute(f"ATTACH '{scratch}' AS sc (READ_ONLY)")
    tf = lambda s: qualify_name(s, "sc")
    plan = "\n".join(r[1] for r in agent.execute("EXPLAIN " + tf(wrap(0, parts[0]))).fetchall())
    b = run(agent, tf)
    agent.close()
    print(f"  Path B  scratch name + agent RO conn (attach) : {b:7.1f} ms/part  name={nrows:,}")

    # ---------- Path A ----------
    f = "/tmp/pathb_a.duckdb"
    shutil.copy2(SAMPLE, f)
    rw = duckdb.connect(f, config=CFG)
    rw.execute(f'CREATE OR REPLACE TABLE "{NAME}" AS ({prefix.rstrip().rstrip(";")}\nSELECT * FROM "{NAME}")')
    rw.close()
    ro = duckdb.connect(f, read_only=True, config=CFG)
    a = run(ro)
    ro.close()
    print(f"  Path A  bare regular name on sample, RO-execute: {a:7.1f} ms/part")

    os.remove(scratch); os.remove(f)
    print("\n-- Path B plan (part0): filtered SEQ_SCANs on sc.name => filter-then-join --")
    for l in plan.splitlines():
        if any(k in l for k in ("JOIN", "SEQ_SCAN", "Table:", "Rows")):
            print("   " + l[:72])


if __name__ == "__main__":
    main()
