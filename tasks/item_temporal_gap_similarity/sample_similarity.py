#!/usr/bin/env python3
"""
Randomly sample k item pairs and compute their temporal-gap similarity.

Usage:
    python sample_similarity.py --k <k> [--sf <sf>] [--seed <seed>]

Output is written to stdout as CSV.
"""
import argparse
import random
from pathlib import Path

import duckdb

TASK_DIR  = Path(__file__).parent
REPO_ROOT = TASK_DIR.parent.parent
SQL_TEMPLATE = (TASK_DIR / "similarity.sql").read_text()


def compute_similarity(con: duckdb.DuckDBPyConnection, x: int, y: int) -> dict:
    sql = SQL_TEMPLATE.replace("{X}", str(x)).replace("{Y}", str(y))
    rel  = con.execute(sql)
    cols = [desc[0] for desc in rel.description]
    row  = rel.fetchone()
    return dict(zip(cols, row))


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--k",    type=int, required=True,
                        help="Number of item pairs to sample")
    parser.add_argument("--sf",  default="1",
                        help="TPC-DS scale factor (default: 1)")
    parser.add_argument("--seed", type=int, default=None,
                        help="Random seed for reproducibility")
    args = parser.parse_args()

    db_path = REPO_ROOT / "tpcds" / "databases" / f"base_sf{args.sf}.duckdb"
    con = duckdb.connect(str(db_path), read_only=True)

    all_items = [
        row[0] for row in con.execute(
            "SELECT i_item_sk FROM item ORDER BY i_item_sk",
        ).fetchall()
    ]

    n_pairs = len(all_items) * (len(all_items) - 1) // 2
    k = min(args.k, n_pairs)
    if k < args.k:
        print(f"# [warn] k={args.k} exceeds available pairs ({n_pairs}); sampling all")

    rng = random.Random(args.seed)
    sampled_pairs: list[tuple[int, int]] = []
    seen: set[tuple[int, int]] = set()
    while len(sampled_pairs) < k:
        x, y = rng.sample(all_items, 2)
        if x > y:
            x, y = y, x
        if (x, y) not in seen:
            seen.add((x, y))
            sampled_pairs.append((x, y))

    def fmt(v) -> str:
        return "" if v is None else str(v)

    COLS = ["item_x", "item_y", "n_shared_customers", "mean_min_gap_days",
            "coverage", "proximity", "occasion_rate", "channel_consistency", "similarity"]

    results = []
    print(",".join(COLS))
    for x, y in sampled_pairs:
        r = compute_similarity(con, x, y)
        results.append(r)
        print(",".join(fmt(r[c]) for c in COLS))

    con.close()

    best = max(
        (r for r in results if r["item_x"] != r["item_y"]),
        key=lambda r: r["similarity"] or 0.0,
    )
    print()
    print("# best pair:")
    print(",".join(fmt(best[c]) for c in COLS))


if __name__ == "__main__":
    main()
