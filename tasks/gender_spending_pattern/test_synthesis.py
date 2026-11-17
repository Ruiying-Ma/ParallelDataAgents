#!/usr/bin/env python3
"""
test_synthesis.py  —  gender_spending_pattern_2attr task validation

Run after `python run.py` to verify that db.duckdb was synthesized correctly.

  Suite A — net_paid lower-order marginals (should be similar across genders)
    A1: both 1-way marginals

  Suite B — other sales columns, full 2-way distribution (should be similar)
    B1: net_profit
    B2: ext_list_price
    B3: quantity
    B4: net_paid_inc_tax

  Sanity check: 2-way net_paid (must show large signal; printed for reference)

PASS criterion: max |F% − M%| < THRESHOLD for every group in the distribution.
"""

import argparse
import os
import sys
from itertools import combinations
import duckdb
import pandas as pd

parser = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
parser.add_argument("--db", default=None,
                    help="Path to db.duckdb to validate "
                         "(default: db.duckdb next to this script)")
args = parser.parse_args()

_HERE     = os.path.dirname(os.path.abspath(__file__))
DB        = args.db if args.db else os.path.join(_HERE, "db.duckdb")
THRESHOLD = 0.5   # percentage points — noise ~0.1%, signal is large at 2-way

ATTRS = ["channel_online", "item_price_high"]

OTHER_COLS = {
    "net_profit":      ("ss_net_profit",       "cs_net_profit",       "ws_net_profit"),
    "ext_list_price":  ("ss_ext_list_price",   "cs_ext_list_price",   "ws_ext_list_price"),
    "quantity":        ("ss_quantity",          "cs_quantity",         "ws_quantity"),
    "net_paid_inc_tax":("ss_net_paid_inc_tax",  "cs_net_paid_inc_tax", "ws_net_paid_inc_tax"),
}

ITEM_SQL = """
CREATE OR REPLACE TEMP TABLE item_binary AS
SELECT i_item_sk,
       CASE WHEN i_current_price >= (
           SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY i_current_price)
           FROM item WHERE i_current_price IS NOT NULL
       ) THEN 1 ELSE 0 END AS item_price_high
FROM item;
"""

CHANNEL_META = [
    ("store_sales",   "ss_cdemo_sk",      "ss_item_sk", 0),
    ("catalog_sales", "cs_bill_cdemo_sk", "cs_item_sk", 1),
    ("web_sales",     "ws_bill_cdemo_sk", "ws_item_sk", 1),
]


def build_all_sales(con: duckdb.DuckDBPyConnection, paid_cols: tuple[str, str, str]):
    """
    Materialise all_sales with the 2 group-key attributes, gender, and one
    value column (drawn from the per-channel column names in paid_cols).
    """
    frags = []
    for (t, demo, item, online), paid in zip(CHANNEL_META, paid_cols):
        frags.append(f"""
            SELECT cd.cd_gender                                        AS gender,
                   ib.item_price_high,
                   {online}                                            AS channel_online,
                   {t}.{paid}                                          AS value
            FROM {t}
            JOIN customer_demographics cd ON {t}.{demo}  = cd.cd_demo_sk
            JOIN item_binary           ib ON {t}.{item}  = ib.i_item_sk
            WHERE {t}.{paid} IS NOT NULL AND cd.cd_gender IN ('F', 'M')""")

    con.execute(
        "CREATE OR REPLACE TEMP TABLE all_sales AS " + " UNION ALL ".join(frags)
    )


def distribution(con: duckdb.DuckDBPyConnection, group_cols: list[str]) -> pd.DataFrame:
    """Return F% and M% for every combination of group_cols values."""
    cols_sql = ", ".join(group_cols)
    df = con.execute(f"""
        SELECT {cols_sql},
               SUM(CASE WHEN gender='F' THEN value ELSE 0 END) * 100.0 /
                   (SELECT SUM(value) FROM all_sales WHERE gender='F') AS f_pct,
               SUM(CASE WHEN gender='M' THEN value ELSE 0 END) * 100.0 /
                   (SELECT SUM(value) FROM all_sales WHERE gender='M') AS m_pct
        FROM all_sales
        GROUP BY {cols_sql}
        ORDER BY {cols_sql}
    """).fetchdf()
    df["diff"] = (df["f_pct"] - df["m_pct"]).abs()
    return df


def run_test(label: str, df: pd.DataFrame, verbose: bool = False) -> bool:
    max_diff = df["diff"].max()
    passed   = max_diff < THRESHOLD
    tag      = "PASS" if passed else "FAIL"
    print(f"  [{tag}]  {label:<55}  max |F%−M%| = {max_diff:.4f}%")
    if verbose or not passed:
        print(df.to_string(index=False, float_format="%.4f"))
    return passed


# ── Main ──────────────────────────────────────────────────────────────────────

if not os.path.exists(DB):
    print(f"ERROR: {DB} not found. Run `python run.py` first.")
    sys.exit(1)

con = duckdb.connect(DB, read_only=True)
con.execute(ITEM_SQL)

NET_PAID_COLS = ("ss_net_paid", "cs_net_paid", "ws_net_paid")
results: list[bool] = []

# ── Suite A: net_paid lower-order marginals ───────────────────────────────────
print(f"\n{'='*72}")
print("Suite A — net_paid: 1-way marginals (expect PASS, max diff < 0.5%)")
print(f"{'='*72}")

build_all_sales(con, NET_PAID_COLS)

for k in (1,):
    for combo in combinations(ATTRS, k):
        label = f"{k}-way: ({', '.join(combo)})"
        df    = distribution(con, list(combo))
        results.append(run_test(label, df))

# ── Sanity check: 2-way net_paid ─────────────────────────────────────────────
print(f"\n{'='*72}")
print("Sanity check — net_paid 2-way (expect large |F%−M%|)")
print(f"{'='*72}")
df2 = distribution(con, ATTRS)
print(df2.to_string(index=False, float_format="%.4f"))
print(f"\n  2-way max |F%−M%| = {df2['diff'].max():.4f}%  "
      f"({'signal detected ✓' if df2['diff'].max() > 1.0 else 'WARNING: signal too weak'})")

# ── Suite B: net_profit — 1-, 2-way ──────────────────────────────────────────
print(f"\n{'='*72}")
print("Suite B — net_profit: 1-, 2-way distributions (all expect PASS < 0.5%)")
print(f"{'='*72}")

build_all_sales(con, OTHER_COLS["net_profit"])
for k in (1, 2):
    for combo in (combinations(ATTRS, k) if k < 2 else [tuple(ATTRS)]):
        label = f"{k}-way net_profit: ({', '.join(combo)})"
        df    = distribution(con, list(combo))
        results.append(run_test(label, df))

# ── Suite C: other columns, 2-way only ────────────────────────────────────────
print(f"\n{'='*72}")
print("Suite C — other sales columns: 2-way distribution (expect PASS, max diff < 0.5%)")
print(f"{'='*72}")

for col_label, paid_cols in OTHER_COLS.items():
    if col_label == "net_profit":
        continue   # already covered in Suite B
    build_all_sales(con, paid_cols)
    df = distribution(con, ATTRS)
    results.append(run_test(f"2-way {col_label}", df))

con.close()

# ── Summary ───────────────────────────────────────────────────────────────────
n_pass = sum(results)
n_fail = len(results) - n_pass
print(f"\n{'='*72}")
print(f"Results: {n_pass}/{len(results)} passed, {n_fail} failed")
print(f"{'='*72}")
sys.exit(0 if n_fail == 0 else 1)
