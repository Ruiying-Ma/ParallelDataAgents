#!/usr/bin/env python3
"""Universe sample of one ROOT table's key + join-synopsis closure (experiment).

Same method as tasks/habitual_returner_discovery_v2/_sample_db.py, with the root
table as a parameter (habitual_returner_v2: customer; trend_diagnosis_hard: item):

  1. Universe sample of the root key: a seeded draw of exactly N root rows
     (hash(xor(hash(rowid), mix)) ranking; _sample_db_common.seeded_select_sql).
  2. Every row of every table with a foreign key to the root whose key is in the
     draw -- UNION over the table's FK columns to the root (from the TPC-DS FK
     edge list; schema-driven, task-agnostic).
  3. Join-synopsis closure (Acharya et al.) from all kept rows: every referenced
     row, recursively, each FK closed separately and UNIONed in the referenced table.
  4. Every other table: per-table rule with ratio 1, min = max = N (no closure).

Usage:
    python universe_sample.py <full.duckdb> <out.duckdb> --root item --n 2000 [--seed 0]
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tasks"))
import _sample_db_common as common  # noqa: E402

ROOT_KEY = {"item": "i_item_sk", "customer": "c_customer_sk"}


def build(full, out, *, root, n, seed=0, log=print):
    out = Path(out)
    for p in (out, Path(str(out) + ".wal")):
        if p.exists():
            os.remove(p)
    t0 = time.time()
    con = duckdb.connect(str(out))
    con.execute(f"ATTACH '{full}' AS _dl_orig (READ_ONLY)")
    tables = common._list_tables(con, "_dl_orig")
    edges = common._applicable_edges(con, common.TPCDS_FK_EDGES)
    modes = {}
    # 1. universe sample of the root key.
    nroot = con.execute(f'SELECT count(*) FROM _dl_orig.main."{root}"').fetchone()[0]
    sql, mode = common.seeded_select_sql(root, "_dl_orig", n=nroot, min_rows=n, max_rows=n,
                                         sample_ratio=1.0, seed=seed)
    con.execute(f"CREATE TEMP TABLE _keys AS SELECT {ROOT_KEY[root]} AS k FROM ({sql})")
    con.execute(f'CREATE TABLE main."{root}" AS SELECT * FROM _dl_orig.main."{root}" '
                f"WHERE {ROOT_KEY[root]} IN (SELECT k FROM _keys)")
    modes[root] = f"universe_{mode}"
    # 2. rows referencing a sampled key through ANY of their FKs to the root.
    fks: dict = {}
    for child, fk, parent, _pk in edges:
        if parent == root and child != root:
            fks.setdefault(child, []).append(fk)
    for child, cols in sorted(fks.items()):
        cond = " OR ".join(f'"{c}" IN (SELECT k FROM _keys)' for c in cols)
        con.execute(f'CREATE TABLE main."{child}" AS SELECT * FROM _dl_orig.main."{child}" WHERE {cond}')
        modes[child] = "rows_of_sampled_" + root + "(" + "|".join(cols) + ")"
    # 3. union closure; reached tables start empty.
    cedges, reached = common.closure_edges(edges, start=set(fks) | {root})
    for t in tables:
        if t in reached and t not in modes:
            con.execute(f'CREATE TABLE main."{t}" AS SELECT * FROM _dl_orig.main."{t}" LIMIT 0')
            modes[t] = "closure"
    common._fk_close_conn(con, "_dl_orig", cedges)
    # 4. everything else: per-table rule.
    for t in tables:
        if t not in modes:
            nt = con.execute(f'SELECT count(*) FROM _dl_orig.main."{t}"').fetchone()[0]
            sql, mode = common.seeded_select_sql(t, "_dl_orig", n=nt, min_rows=n, max_rows=n,
                                                 sample_ratio=1.0, seed=seed)
            con.execute(f'CREATE TABLE main."{t}" AS {sql}')
            modes[t] = mode
    con.execute("DETACH _dl_orig")
    con.close()
    log(f"[universe] root={root} n={n} seed={seed} -> {out} "
        f"({out.stat().st_size/1e6:.0f} MB, {time.time()-t0:.0f}s)")
    return modes


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("full"); ap.add_argument("out")
    ap.add_argument("--root", required=True, choices=sorted(ROOT_KEY))
    ap.add_argument("--n", type=int, required=True)
    ap.add_argument("--seed", type=int, default=0)
    a = ap.parse_args()
    for k, v in build(a.full, a.out, root=a.root, n=a.n, seed=a.seed).items():
        print(f"  {k:24} {v}")
