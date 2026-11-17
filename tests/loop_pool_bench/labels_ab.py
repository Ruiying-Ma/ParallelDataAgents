"""Bisect the wrap_pool loop slowdown vs setting2 on ONE sample.

Three ways to build the :memory: instance, then run the SAME 732 parts via an
8-worker pool (warm once, then timed). Prints ms/part + the `name` row count, and
dumps a one-part EXPLAIN for arm A vs arm C so we can see any plan difference.

  A  wrap_pool exact : pass-through VIEW for every sample table (incl. labels);
                       materialize `name` through the views (bare table names).
  B  A + labels COPY : same, but habitual_returner_labels is copied to memory.
  C  setting2 exact  : NO views; copy labels; materialize `name` from
                       s.-qualified base tables (common.qualify_base_tables).

Usage: python labels_ab.py [sample_db]   (default: db.duckdb)
"""
from __future__ import annotations
import duckdb, re, json, time, threading, sys
from concurrent.futures import ThreadPoolExecutor
import common

SAMPLE = sys.argv[1] if len(sys.argv) > 1 else common.SAMPLE_DB
prefix, parts, _ = common.load_captured()
NAME = common.cte_terminal_name(prefix)


def _views(db, skip=()):
    for (t,) in db.execute("select table_name from duckdb_tables() "
                           "where database_name='s' and schema_name='main'").fetchall():
        if t in skip:
            continue
        db.execute(f'CREATE VIEW "{t}" AS SELECT * FROM s."{t}"')


def build(mode: str):
    db = duckdb.connect(":memory:", config={
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS})
    db.execute(f"ATTACH '{SAMPLE}' AS s (READ_ONLY)")
    if mode == "A":                                   # wrap_pool: all views, labels a view
        _views(db)
        db.execute(f'CREATE TABLE "{NAME}" AS ({prefix.rstrip().rstrip(";")}\nSELECT * FROM "{NAME}")')
    elif mode == "B":                                 # all views, labels copied
        _views(db, skip=("habitual_returner_labels",))
        db.execute('CREATE TABLE habitual_returner_labels AS SELECT * FROM s.habitual_returner_labels')
        db.execute(f'CREATE TABLE "{NAME}" AS ({prefix.rstrip().rstrip(";")}\nSELECT * FROM "{NAME}")')
    elif mode == "C":                                 # setting2 exact: no views, s.-qualified
        db.execute('CREATE TABLE habitual_returner_labels AS SELECT * FROM s.habitual_returner_labels')
        qprefix = common.qualify_base_tables(prefix)
        db.execute(f'CREATE TABLE "{NAME}" AS ({qprefix}\nSELECT * FROM "{NAME}")')
    return db


def wrap(i, p):
    return f"SELECT {i} AS __qidx, _dl.* FROM (\n{p}\n) AS _dl"


_tl = threading.local()


def run_all(db):
    items = list(enumerate(parts))
    def one(it):
        if not hasattr(_tl, "c"):
            _tl.c = db.cursor()
        _tl.c.execute(wrap(*it)).df()
    with ThreadPoolExecutor(max_workers=8) as ex:  # warm
        list(ex.map(one, items))
    t = time.perf_counter()
    with ThreadPoolExecutor(max_workers=8) as ex:
        list(ex.map(one, items))
    return time.perf_counter() - t


def main():
    print(f"[labels_ab] sample={SAMPLE}  parts={len(parts)}")
    plans = {}
    for mode, label in [("A", "wrap_pool (all views)"),
                        ("B", "all views + labels copy"),
                        ("C", "setting2 exact (s.-qualified, no views)")]:
        db = build(mode)
        nrows = db.execute(f'SELECT count(*) FROM "{NAME}"').fetchone()[0]
        plans[mode] = "\n".join(r[1] for r in db.execute("EXPLAIN " + wrap(0, parts[0])).fetchall())
        d = run_all(db)
        print(f"  {mode} {label:42s}: {d:7.2f}s  ({d/len(parts)*1000:6.1f} ms/part)  name={nrows:,}", flush=True)
        db.close()
    # show where the plans diverge
    def keep(t): return "\n".join(l for l in t.splitlines()
                                  if any(k in l for k in ("JOIN", "SCAN", "FILTER", "Rows", "name")))
    print("\n---- arm A plan (part 0) ----\n" + keep(plans["A"])[:1500])
    print("\n---- arm C plan (part 0) ----\n" + keep(plans["C"])[:1500])


if __name__ == "__main__":
    main()
