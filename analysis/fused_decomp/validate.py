#!/usr/bin/env python3
"""Check the decompositions in results_main/abl/fused_decomp/queries/<name>/pieces.json (see SPEC.md).

Static (all): >= 2 pieces, distinct labels, each piece parses in its dialect, same number of output columns,
the UNION ALL of all pieces parses. DuckDB queries also run on a local sf1 database (cp: db_cache sf1; fd_hard:
paragent_scratch fd_hard_sf1; td_a: base_sf1 -- td_a only changes values): the original, each piece and the
UNION ALL, printing rows and seconds, and the first rows of each for an eye check (--show).
Usage: validate.py [name ...] [--show] [--no-run]
"""
import glob
import json
import os
import re
import sys
import time

import duckdb
import sqlglot
from sqlglot import exp

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
Q = os.path.join(ROOT, "results_main", "abl", "fused_decomp", "queries")
HOME = os.path.expanduser("~")
LOCAL_DB = {"cp": f"{HOME}/db_cache/correlated_pairs/sf1/db.duckdb",
            "fd_hard": f"{HOME}/paragent_scratch/fd_hard_sf1/db.duckdb",
            "td_a": f"{ROOT}/tpcds/databases/base_sf1.duckdb"}


def strip_comments(sql):
    return "\n".join(l for l in sql.splitlines() if not l.lstrip().startswith("--")).strip().rstrip(";")


def ncols(sql, dialect):
    t = sqlglot.parse_one(sql, read=dialect)
    while isinstance(t, (exp.Union, exp.Subquery)):
        t = t.left if isinstance(t, exp.Union) else t.this
    sel = t if isinstance(t, exp.Select) else t.find(exp.Select)
    if any(isinstance(e, exp.Star) for e in sel.expressions):
        return None
    return len(sel.expressions)


def check(name, show=False, run=True):
    d = os.path.join(Q, name)
    orig = open(os.path.join(d, "original.sql")).read()
    task = re.search(r"task: (\S+)", orig).group(1)
    pf = os.path.join(d, "pieces.json")
    if not os.path.exists(pf):
        return print(f"{name}: no pieces.json")
    P = json.load(open(pf))
    dialect = "duckdb" if P["engine"] == "duckdb" else "postgres"
    pieces = P["pieces"]
    errs = []
    if len(pieces) < 2:
        errs.append("fewer than 2 pieces")
    if len({p["label"] for p in pieces}) != len(pieces):
        errs.append("labels not distinct")
    cols = []
    for p in pieces:
        if p["sql"].rstrip().endswith(";"):
            errs.append(f"{p['label']}: trailing ;")
        try:
            cols.append(ncols(p["sql"], dialect))
        except Exception as e:
            errs.append(f"{p['label']}: parse error {str(e)[:120]}")
    if len(set(cols)) > 1:
        errs.append(f"column counts differ {cols}")
    union = "\nUNION ALL\n".join(p["sql"] for p in pieces)
    try:
        sqlglot.parse_one(union, read=dialect)
    except Exception as e:
        errs.append(f"union parse error {str(e)[:120]}")
    print(f"== {name}: {len(pieces)} pieces, {cols[0] if cols else '?'} cols, static {'OK' if not errs else 'FAIL'}")
    for e in errs:
        print("   ", e)
    if not run or P["engine"] != "duckdb" or errs:
        return not errs
    con = duckdb.connect(LOCAL_DB[task], read_only=True)
    con.execute("SET threads=8")

    def go(lbl, sql):
        t = time.time()
        try:
            r = con.execute(sql).fetchall()
            print(f"   {lbl:28} {len(r):6} rows {time.time() - t:7.2f}s" + (f"  {r[:3]}" if show else ""))
            return True
        except Exception as e:
            print(f"   {lbl:28} ERROR {str(e)[:200]}")
            return False
    ok = go("original", strip_comments(orig))
    for p in pieces:
        ok &= go(p["label"][:28], p["sql"])
    ok &= go("UNION ALL (all pieces)", union)
    return ok and not errs


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    names = args or sorted(os.listdir(Q))
    for n in names:
        check(n, show="--show" in sys.argv, run="--no-run" not in sys.argv)
