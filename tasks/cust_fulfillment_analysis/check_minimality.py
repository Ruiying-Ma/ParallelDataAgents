#!/usr/bin/env python3
"""Minimality check for the cust_fulfillment_analysis ground-truth FD.

HARNESS-ONLY (lives under tasks/, never shipped into the agent-readable project).
It complements ground_truth.sql: that script proves the 3-attribute set

    {s_number_employees, d_dow, c_preferred_cust_flag} -> ss_cust_fulfillment

is an exact FD; this script proves that set is MINIMAL by sweeping every proper
subset of size 1 and 2 and confirming that NONE of them already determines the
target.

A subset "determines" the target iff grouping by it yields exactly one distinct
ss_cust_fulfillment per group (max_scores_per_group == 1). For the 3-set to be
minimal, every size-1 and size-2 subset must FAIL to determine (max > 1).

store_sales is assumed CLEANED (per-ticket NULL FKs back-filled) and the
determinant value columns NULL-filled, so LEFT JOINs recover every row without
introducing NULLs.

Usage:
    python check_minimality.py [--db path/to/db.duckdb]

Exit code 0 if minimal, 1 otherwise.
"""
from __future__ import annotations

import argparse
import itertools
import sys

import duckdb

# determinant attribute -> (column expression, join table alias, join predicate)
ATTRS = {
    "s_number_employees":    ("s.s_number_employees",    "store s",    "ss.ss_store_sk = s.s_store_sk"),
    "d_dow":                 ("d.d_dow",                 "date_dim d", "ss.ss_sold_date_sk = d.d_date_sk"),
    "c_preferred_cust_flag": ("c.c_preferred_cust_flag", "customer c", "ss.ss_customer_sk = c.c_customer_sk"),
}
TARGET = "ss.ss_cust_fulfillment"


def max_scores_per_group(con, subset) -> int:
    """Max number of distinct target values within any group formed by `subset`."""
    cols  = [ATTRS[a][0] for a in subset]
    joins = "".join(f"\n            LEFT JOIN {ATTRS[a][1]} ON {ATTRS[a][2]}" for a in subset)
    sql = f"""
        SELECT MAX(n_scores) FROM (
            SELECT COUNT(DISTINCT {TARGET}) AS n_scores
            FROM store_sales ss{joins}
            GROUP BY {", ".join(cols)}
        )
    """
    return con.execute(sql).fetchone()[0]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", default="db.duckdb", help="path to the injected db.duckdb")
    args = ap.parse_args()

    keys = list(ATTRS)
    subsets = [c for r in (1, 2) for c in itertools.combinations(keys, r)]

    con = duckdb.connect(args.db, read_only=True)
    try:
        print(f"Minimality sweep over size-1 and size-2 subsets of "
              f"{{{', '.join(keys)}}}")
        print("(a subset is BAD for minimality if it already determines the "
              "target: max_scores/group == 1)\n")
        print(f"  {'subset':<42}{'max_scores/group':>18}  determines target?")
        minimal = True
        for subset in subsets:
            m = max_scores_per_group(con, subset)
            determines = (m == 1)
            if determines:
                minimal = False
            verdict = "YES -> NOT MINIMAL" if determines else "no"
            print(f"  {', '.join(subset):<42}{m:>18}  {verdict}")
    finally:
        con.close()

    print()
    if minimal:
        print("RESULT: MINIMAL — no size-1 or size-2 subset determines the "
              "target, so the 3-attribute determinant is minimal.")
        return 0
    print("RESULT: NOT MINIMAL — a proper subset already determines the target "
          "(see rows marked above).")
    return 1


if __name__ == "__main__":
    sys.exit(main())
