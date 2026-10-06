#!/usr/bin/env python3
"""Validate pgloop/_spill.py against PostgreSQL's planner itself.

For each query and each test ``work_mem``, plan it (plain EXPLAIN) at that
``work_mem`` and at 1TB. When both plans have the SAME shape, an operator's own
cost changes iff the planner predicted a spill for it (its spill test adds disk
I/O to that operator's cost only). The Python prediction must agree:

* Sort / Materialize / HashAggregate: the operator's self cost
  (Total Cost - children's Total Cost) differs between the two plans;
* Hash: the batching cost is charged to the parent Hash Join, so its self cost.

Usage:
    PGHOST=localhost PGPORT=55433 PGUSER=postgres \
      python test_spill.py --db tpcds1 --sqls ../../tpcds/sqls
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "wrap_pool_pertable"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import psycopg  # noqa: E402

from wrap_pool_pertable import _spill  # noqa: E402
from wrap_pool_pertable._estimate import explain, spill_ctx  # noqa: E402

WORK_MEMS_KB = [64, 256, 1024, 4096, 16384]
SYNTHETIC = [
    "SELECT ss_customer_sk, ss_net_paid FROM store_sales ORDER BY ss_net_paid DESC",
    "SELECT ss_customer_sk, count(*), sum(ss_net_paid) FROM store_sales GROUP BY 1",
    "SELECT * FROM store_sales ss JOIN customer c ON ss.ss_customer_sk = c.c_customer_sk",
    "SELECT * FROM store_sales ss JOIN store_returns sr ON ss.ss_item_sk = sr.sr_item_sk "
    "AND ss.ss_ticket_number = sr.sr_ticket_number",
    "SELECT i_category, count(DISTINCT ss_customer_sk) FROM store_sales JOIN item "
    "ON ss_item_sk = i_item_sk GROUP BY 1",
    "SELECT * FROM item i1, item i2 WHERE i1.i_brand_id < i2.i_brand_id LIMIT 10",
    "SELECT c_customer_sk FROM customer ORDER BY c_birth_year LIMIT 50",
]


_SHAPE_KEYS = ("Node Type", "Strategy", "Partial Mode", "Parent Relationship",
               "Join Type", "Parallel Aware", "Relation Name", "Hash Cond",
               "Merge Cond", "Join Filter", "Filter", "Sort Key", "Group Key",
               "Plan Rows", "Plan Width", "Workers Planned", "Subplan Name")


def shape(node):
    """Everything that feeds a spill test: identical shapes => identical inputs."""
    return (tuple(str(node.get(k)) for k in _SHAPE_KEYS),
            tuple(shape(c) for c in node.get("Plans") or []))


def self_cost(node):
    return float(node["Total Cost"]) - sum(float(c["Total Cost"])
                                          for c in node.get("Plans") or [])


def walk_chain(node, chain=()):
    yield node, list(chain)
    for c in node.get("Plans") or []:
        yield from walk_chain(c, chain + (node,))


def check(conn, sql, wm):
    conn.execute(f"SET work_mem = '{wm}kB'")
    ctx = spill_ctx(conn)
    p_low = explain(conn, sql)
    conn.execute("SET work_mem = '1TB'")
    p_inf = explain(conn, sql)
    if shape(p_low) != shape(p_inf):
        return None
    out = []
    for (n_lo, ch_lo), (n_inf, ch_inf) in zip(walk_chain(p_low), walk_chain(p_inf)):
        pred = _spill.node_spills(n_lo, ch_lo, ctx)
        if pred is None:
            continue
        nt = n_lo.get("Node Type")
        # a Hash node's batching cost is charged to its parent Hash Join
        a, b = (ch_lo[-1], ch_inf[-1]) if nt == "Hash" else (n_lo, n_inf)
        # EXPLAIN prints costs to 2 decimals: a self cost (total - children)
        # carries up to 0.005 rounding per term.
        tol = 0.005 * (1 + len(a.get("Plans") or [])) * 2 + 1e-9
        truth = abs(self_cost(a) - self_cost(b)) > tol
        out.append((nt, truth, pred))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--sqls", default=None)
    a = ap.parse_args()
    queries = list(SYNTHETIC)
    if a.sqls:
        queries += [p.read_text() for p in sorted(Path(a.sqls).glob("*.sql"))]
    conn = psycopg.connect(dbname=a.db, autocommit=True)
    n_q = n_same = 0
    agree, disagree = 0, []
    by_type = {}
    for qi, q in enumerate(queries):
        q = q.strip().rstrip(";")
        for wm in WORK_MEMS_KB:
            try:
                res = check(conn, q, wm)
            except Exception:
                conn.execute("RESET work_mem")
                break
            n_q += 1
            if res is None:
                continue
            n_same += 1
            for nt, truth, pred in res:
                d = by_type.setdefault(nt, [0, 0, 0])   # nodes, true spills, mismatches
                d[0] += 1
                d[1] += int(truth)
                if truth == pred:
                    agree += 1
                else:
                    d[2] += 1
                    disagree.append((qi, wm, nt, truth, pred))
    print(f"plans compared: {n_same} same-shape of {n_q} (query, work_mem) pairs")
    for nt, (n, sp, mm) in sorted(by_type.items()):
        print(f"  {nt:12} nodes={n:5}  planner-spills={sp:4}  mismatches={mm}")
    print(f"agree={agree} disagree={len(disagree)}")
    for x in disagree[:20]:
        print("  MISMATCH query#%d work_mem=%dkB %s planner=%s python=%s" % x)
    return 1 if disagree else 0


if __name__ == "__main__":
    sys.exit(main())
