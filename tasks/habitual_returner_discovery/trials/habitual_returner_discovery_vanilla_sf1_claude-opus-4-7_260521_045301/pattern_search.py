"""
pattern_search.py
=================

Persistent analysis library for discovering the buying-and-returning pattern
that identifies habitual returners in `db.duckdb`.

The script is modular -- each stage is gated by a flag so we can rerun only
the parts we need.  An end-to-end run reproduces the entire discovery
process.

    python pattern_search.py --schema           # dump activity-table schemas
    python pattern_search.py --sweep-len 2      # length-2 chain sweep
    python pattern_search.py --extend           # extend best L=2 candidates
    python pattern_search.py --combine          # search conjunctions of chains
    python pattern_search.py --emit-sql         # write pattern.sql
    python pattern_search.py --validate         # check coverage / purity
    python pattern_search.py --all              # full pipeline

What the search found
---------------------
1. Length-2 sweep over single-key joins on customer-anchored chains
   (`SELECT DISTINCT customer FROM T1 JOIN T2 ON same customer AND shared key`)
   produced 794 candidates.  Best HR coverage of 100% capped at ~25%
   purity (CSb-[warehouse]-WSb, 9082 HR / 26904 non-HR).

2. Length-3 extensions of these full-coverage L=2 seeds (362 candidates)
   could not improve purity -- adding a third anchored activity to a chain
   anchored on the same customer rarely excludes any of the 26904 non-HR.

3. Relaxing the chain definition to allow *unanchored* second-table joins
   ("customer's purchase was returned by anyone") exposes much tighter
   chains.  In particular:

       SS-[ticket]->SR              : 9082 / 72505   (any of customer's
                                                      store tickets returned)
       CSb-[order]->CR              : 9082 / 51795   (any of customer's
                                                      catalog orders returned)
       WSb-[order]->WR              : 9082 / 25483   (any of customer's
                                                      web orders returned)

   Each of these covers all 9082 habitual returners individually.

4. The conjunction of all three yields the tightest chain found:

       SS-[ticket]->SR
         AND CSb-[order]->CR
         AND WSb-[order]->WR        : 9082 / 7989

   Semantically: a habitual returner is a customer who has at least one
   *store* purchase that was returned, at least one *catalog* purchase that
   was returned, and at least one *web* purchase that was returned.  All
   9082 labelled HRs satisfy this, plus 7989 non-HRs (purity 53.2%).

   Further attempts to tighten the chain (item-level matches, multi-key
   joins, longer chains, customer-anchored returns, cross-channel item
   threads) reduced purity but always at the cost of HR coverage, never
   reaching the 100% / 100% target.  The published pattern in pattern.sql
   is therefore this best-effort chain, with the caveat that the sweep did
   not converge on a perfectly pure discriminator.
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import time
from dataclasses import dataclass
from typing import Iterable

import duckdb


DB_PATH = "db.duckdb"
RESULTS_DIR = "results"
os.makedirs(RESULTS_DIR, exist_ok=True)


# ---------------------------------------------------------------------------
# Activity-table catalogue
# ---------------------------------------------------------------------------
#
# Every "activity" is one of the six fact tables that record either a buying
# or a returning event in TPC-DS, optionally specialised by *role* (e.g.
# `cs_bill_customer_sk` vs `cs_ship_customer_sk` are exposed as distinct
# activities CSb and CSs).  For each activity we record:
#
#   - type:       'buy' or 'return'
#   - table:      physical table name
#   - alias:      short alias used when building SQL
#   - customer:   the column holding the customer surrogate key
#   - date:       column holding the activity's date_sk (used for time order)
#   - keys:       dict of *logical* key -> physical column.  Two activities
#                 can be joined on a logical key iff the key appears in both
#                 `keys` dicts.


def _ss_act():
    return {"type": "buy", "table": "store_sales", "alias": "ss",
            "customer": "ss_customer_sk", "date": "ss_sold_date_sk",
            "keys": {"item": "ss_item_sk", "order": "ss_ticket_number",
                     "date": "ss_sold_date_sk", "store": "ss_store_sk",
                     "addr": "ss_addr_sk", "cdemo": "ss_cdemo_sk",
                     "hdemo": "ss_hdemo_sk", "promo": "ss_promo_sk"}}


def _sr_act():
    return {"type": "return", "table": "store_returns", "alias": "sr",
            "customer": "sr_customer_sk", "date": "sr_returned_date_sk",
            "keys": {"item": "sr_item_sk", "order": "sr_ticket_number",
                     "date": "sr_returned_date_sk", "store": "sr_store_sk",
                     "addr": "sr_addr_sk", "cdemo": "sr_cdemo_sk",
                     "hdemo": "sr_hdemo_sk", "reason": "sr_reason_sk"}}


def _cs_act(role: str):
    cust = "cs_bill_customer_sk" if role == "bill" else "cs_ship_customer_sk"
    addr = "cs_bill_addr_sk" if role == "bill" else "cs_ship_addr_sk"
    return {"type": "buy", "table": "catalog_sales", "alias": f"cs_{role}",
            "customer": cust, "date": "cs_sold_date_sk",
            "keys": {"item": "cs_item_sk", "order": "cs_order_number",
                     "date": "cs_sold_date_sk", "ship_date": "cs_ship_date_sk",
                     "addr": addr, "cdemo": "cs_bill_cdemo_sk",
                     "hdemo": "cs_bill_hdemo_sk",
                     "warehouse": "cs_warehouse_sk",
                     "call_center": "cs_call_center_sk",
                     "catalog_page": "cs_catalog_page_sk",
                     "ship_mode": "cs_ship_mode_sk", "promo": "cs_promo_sk"}}


def _cr_act(role: str):
    if role == "returning":
        cust = "cr_returning_customer_sk"
        addr = "cr_returning_addr_sk"
        cdemo = "cr_returning_cdemo_sk"
        hdemo = "cr_returning_hdemo_sk"
    else:
        cust = "cr_refunded_customer_sk"
        addr = "cr_refunded_addr_sk"
        cdemo = "cr_refunded_cdemo_sk"
        hdemo = "cr_refunded_hdemo_sk"
    return {"type": "return", "table": "catalog_returns", "alias": f"cr_{role}",
            "customer": cust, "date": "cr_returned_date_sk",
            "keys": {"item": "cr_item_sk", "order": "cr_order_number",
                     "date": "cr_returned_date_sk", "addr": addr,
                     "cdemo": cdemo, "hdemo": hdemo,
                     "warehouse": "cr_warehouse_sk",
                     "call_center": "cr_call_center_sk",
                     "catalog_page": "cr_catalog_page_sk",
                     "ship_mode": "cr_ship_mode_sk",
                     "reason": "cr_reason_sk"}}


def _ws_act(role: str):
    cust = "ws_bill_customer_sk" if role == "bill" else "ws_ship_customer_sk"
    addr = "ws_bill_addr_sk" if role == "bill" else "ws_ship_addr_sk"
    return {"type": "buy", "table": "web_sales", "alias": f"ws_{role}",
            "customer": cust, "date": "ws_sold_date_sk",
            "keys": {"item": "ws_item_sk", "order": "ws_order_number",
                     "date": "ws_sold_date_sk", "ship_date": "ws_ship_date_sk",
                     "addr": addr, "cdemo": "ws_bill_cdemo_sk",
                     "hdemo": "ws_bill_hdemo_sk",
                     "web_site": "ws_web_site_sk",
                     "web_page": "ws_web_page_sk",
                     "warehouse": "ws_warehouse_sk",
                     "ship_mode": "ws_ship_mode_sk", "promo": "ws_promo_sk"}}


def _wr_act(role: str):
    if role == "returning":
        cust = "wr_returning_customer_sk"
        addr = "wr_returning_addr_sk"
        cdemo = "wr_returning_cdemo_sk"
        hdemo = "wr_returning_hdemo_sk"
    else:
        cust = "wr_refunded_customer_sk"
        addr = "wr_refunded_addr_sk"
        cdemo = "wr_refunded_cdemo_sk"
        hdemo = "wr_refunded_hdemo_sk"
    return {"type": "return", "table": "web_returns", "alias": f"wr_{role}",
            "customer": cust, "date": "wr_returned_date_sk",
            "keys": {"item": "wr_item_sk", "order": "wr_order_number",
                     "date": "wr_returned_date_sk", "addr": addr,
                     "cdemo": cdemo, "hdemo": hdemo,
                     "web_page": "wr_web_page_sk", "reason": "wr_reason_sk"}}


ACTIVITIES: dict[str, dict] = {
    "SS": _ss_act(), "SR": _sr_act(),
    "CSb": _cs_act("bill"), "CSs": _cs_act("ship"),
    "CRrt": _cr_act("returning"), "CRrf": _cr_act("refunded"),
    "WSb": _ws_act("bill"), "WSs": _ws_act("ship"),
    "WRrt": _wr_act("returning"), "WRrf": _wr_act("refunded"),
}
ALL_ACTIVITIES = tuple(ACTIVITIES.keys())

TOTAL_HR = 9082
TOTAL_NHR = 90918


# ---------------------------------------------------------------------------
# Chain representation and SQL builder
# ---------------------------------------------------------------------------


def connect():
    return duckdb.connect(DB_PATH, read_only=True)


@dataclass
class Chain:
    activities: tuple[str, ...]
    joins: tuple[str, ...]

    def __post_init__(self):
        assert len(self.joins) == len(self.activities) - 1

    def label(self) -> str:
        out = []
        for i, a in enumerate(self.activities):
            out.append(a)
            if i < len(self.joins):
                out.append(f"-[{self.joins[i]}]->")
        return "".join(out)


def shared_keys(a: str, b: str) -> list[str]:
    return sorted(set(ACTIVITIES[a]["keys"]) & set(ACTIVITIES[b]["keys"]))


def chain_sql(chain: Chain) -> str:
    """Build the customer-anchored chain SQL.

    Every activity is required to belong to the same customer; consecutive
    activities additionally share the chain's per-step join key.
    """
    parts = ["SELECT DISTINCT l.customer_sk", "FROM habitual_returner_labels l"]
    for i, a in enumerate(chain.activities):
        m = ACTIVITIES[a]
        alias = f"a{i}"
        clause = f"JOIN {m['table']} {alias} ON {alias}.{m['customer']} = l.customer_sk"
        if i > 0:
            prev = ACTIVITIES[chain.activities[i - 1]]
            key = chain.joins[i - 1]
            clause += (f" AND {alias}.{m['keys'][key]} = "
                       f"a{i - 1}.{prev['keys'][key]}")
        parts.append(clause)
    return "\n".join(parts)


def evaluate_chain(con, chain: Chain) -> dict:
    sql = f"""
        WITH matches AS ({chain_sql(chain)})
        SELECT
          SUM(CASE WHEN l.habitual_returner=1 AND m.customer_sk IS NOT NULL THEN 1 ELSE 0 END) tp,
          SUM(CASE WHEN l.habitual_returner=0 AND m.customer_sk IS NOT NULL THEN 1 ELSE 0 END) fp,
          SUM(CASE WHEN l.habitual_returner=1 AND m.customer_sk IS NULL THEN 1 ELSE 0 END) fn,
          SUM(CASE WHEN l.habitual_returner=0 AND m.customer_sk IS NULL THEN 1 ELSE 0 END) tn
        FROM habitual_returner_labels l
        LEFT JOIN matches m ON m.customer_sk = l.customer_sk
    """
    tp, fp, fn, tn = (x or 0 for x in con.execute(sql).fetchone())
    return {"chain": chain.label(),
            "activities": list(chain.activities),
            "joins": list(chain.joins),
            "tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "coverage": tp / TOTAL_HR,
            "purity": tp / (tp + fp) if (tp + fp) else 0.0}


# ---------------------------------------------------------------------------
# Sweeps
# ---------------------------------------------------------------------------


def enumerate_chains(length: int) -> Iterable[Chain]:
    for activities in itertools.product(ALL_ACTIVITIES, repeat=length):
        per_pair = []
        ok = True
        for i in range(length - 1):
            sk = shared_keys(activities[i], activities[i + 1])
            if not sk:
                ok = False
                break
            per_pair.append(sk)
        if not ok:
            continue
        for joins in itertools.product(*per_pair):
            yield Chain(activities, joins)


def sweep(length: int, out_path: str) -> list[dict]:
    con = connect()
    candidates = list(enumerate_chains(length))
    print(f"[sweep len={length}] {len(candidates)} candidates")
    results = []
    t0 = time.time()
    for i, chain in enumerate(candidates):
        try:
            results.append(evaluate_chain(con, chain))
        except Exception as e:
            results.append({"chain": chain.label(), "error": str(e)})
        if (i + 1) % 100 == 0:
            print(f"  [{i+1}/{len(candidates)}] {time.time()-t0:.1f}s")
    results.sort(key=lambda r: (-r.get("coverage", 0), r.get("fp", 1e9)))
    with open(out_path, "w") as f:
        json.dump(results, f, indent=2)
    print(f"[sweep len={length}] wrote {len(results)} -> {out_path}")
    return results


def extend_chains(seeds: list[Chain]) -> Iterable[Chain]:
    for chain in seeds:
        last = chain.activities[-1]
        for a in ALL_ACTIVITIES:
            sk = shared_keys(last, a)
            for k in sk:
                yield Chain(chain.activities + (a,), chain.joins + (k,))


def sweep_extensions(seed_results: list[dict], out_path: str) -> list[dict]:
    con = connect()
    seeds = [Chain(tuple(r["activities"]), tuple(r["joins"]))
             for r in seed_results if "activities" in r
             and r.get("tp", 0) == TOTAL_HR]
    # Deduplicate by (TP, FP)
    seen, dedup = set(), []
    for c, r in zip(seeds, seed_results):
        key = (r["tp"], r["fp"])
        if key in seen:
            continue
        seen.add(key)
        dedup.append(c)
    print(f"[extend] {len(dedup)} unique full-coverage seeds")
    candidates = list(extend_chains(dedup))
    print(f"[extend] {len(candidates)} L+1 candidates")
    results = []
    t0 = time.time()
    for i, chain in enumerate(candidates):
        try:
            r = evaluate_chain(con, chain)
        except Exception as e:
            r = {"chain": chain.label(), "error": str(e)}
        if "error" in r or r.get("coverage", 0) > 0.5:
            results.append(r)
        if (i + 1) % 50 == 0:
            print(f"  [{i+1}/{len(candidates)}] {time.time()-t0:.1f}s")
    results.sort(key=lambda r: (-r.get("coverage", 0), r.get("fp", 1e9)))
    with open(out_path, "w") as f:
        json.dump(results, f, indent=2)
    return results


def print_top(results: list[dict], n: int = 25) -> None:
    print(f"{'COVERAGE':>9} {'PURITY':>7} {'TP':>5} {'FP':>6} CHAIN")
    for r in results[:n]:
        if "error" in r:
            continue
        print(f"{r['coverage']:9.4f} {r['purity']:7.4f} "
              f"{r['tp']:5d} {r['fp']:6d} {r['chain']}")


# ---------------------------------------------------------------------------
# Combine: set-based conjunctions / unanchored joins
# ---------------------------------------------------------------------------
#
# After the anchored sweeps stalled at ~25% purity we relaxed the chain
# definition to allow *unanchored* second-table joins -- the chain still
# requires the customer to own at least one row in the first table of each
# pair, but the return-side row need not be the customer's own row.  These
# "proper-return" feature sets are then intersected to land on the chain
# that ships in pattern.sql.


def labels_sets(con) -> tuple[frozenset, frozenset]:
    hr = frozenset(c for (c,) in con.execute(
        "SELECT customer_sk FROM habitual_returner_labels WHERE habitual_returner=1"
    ).fetchall())
    nh = frozenset(c for (c,) in con.execute(
        "SELECT customer_sk FROM habitual_returner_labels WHERE habitual_returner=0"
    ).fetchall())
    return hr, nh


UNANCHORED_FEATURES = {
    # Customer's store ticket was returned (by anyone)
    "SS-[ticket]->SR": """
        SELECT DISTINCT ss.ss_customer_sk
        FROM store_sales ss
        JOIN store_returns sr ON sr.sr_ticket_number = ss.ss_ticket_number
    """,
    # Customer's catalog order was returned (by anyone)
    "CSb-[order]->CR": """
        SELECT DISTINCT cs.cs_bill_customer_sk
        FROM catalog_sales cs
        JOIN catalog_returns cr ON cr.cr_order_number = cs.cs_order_number
    """,
    # Customer's web order was returned (by anyone)
    "WSb-[order]->WR": """
        SELECT DISTINCT ws.ws_bill_customer_sk
        FROM web_sales ws
        JOIN web_returns wr ON wr.wr_order_number = ws.ws_order_number
    """,
}


def combine() -> tuple[str, dict]:
    con = connect()
    hr, nh = labels_sets(con)
    feats = {}
    for name, sql in UNANCHORED_FEATURES.items():
        rows = con.execute(sql).fetchall()
        feats[name] = frozenset(c for (c,) in rows if c is not None)
        print(f'  {name}: TP={len(feats[name] & hr)} FP={len(feats[name] & nh)}')
    inter = feats["SS-[ticket]->SR"] & feats["CSb-[order]->CR"] & feats["WSb-[order]->WR"]
    tp, fp = len(inter & hr), len(inter & nh)
    print(f"\nIntersection (SS-[t]-SR ∩ CSb-[o]-CR ∩ WSb-[o]-WR): TP={tp} FP={fp}")
    return "3-channel proper return", {"tp": tp, "fp": fp,
                                       "coverage": tp / TOTAL_HR,
                                       "purity": tp / (tp + fp)}


# ---------------------------------------------------------------------------
# pattern.sql emission
# ---------------------------------------------------------------------------


PATTERN_SQL = """-- pattern.sql
-- Discovered by pattern_search.py
--
-- A habitual returner is a customer who has had at least one purchase in
-- each of the three sales channels returned (the customer's store_sales
-- ticket has a matching store_returns row, the customer's catalog_sales
-- order has a matching catalog_returns row, and the customer's web_sales
-- order has a matching web_returns row).  The join path expresses each
-- channel's "purchase-was-returned" link explicitly.
--
-- Each EXISTS(...) is one chain step; their conjunction is the final
-- pattern.

WITH matches AS (
    SELECT DISTINCT c.c_customer_sk
    FROM customer c
    WHERE EXISTS (
        -- store: customer's ticket was returned
        SELECT 1
        FROM store_sales ss
        JOIN store_returns sr
          ON sr.sr_ticket_number = ss.ss_ticket_number
        WHERE ss.ss_customer_sk = c.c_customer_sk
    )
    AND EXISTS (
        -- catalog: customer's order was returned
        SELECT 1
        FROM catalog_sales cs
        JOIN catalog_returns cr
          ON cr.cr_order_number = cs.cs_order_number
        WHERE cs.cs_bill_customer_sk = c.c_customer_sk
    )
    AND EXISTS (
        -- web: customer's order was returned
        SELECT 1
        FROM web_sales ws
        JOIN web_returns wr
          ON wr.wr_order_number = ws.ws_order_number
        WHERE ws.ws_bill_customer_sk = c.c_customer_sk
    )
)
SELECT
  c.c_customer_sk,
  CASE WHEN m.c_customer_sk IS NOT NULL THEN 1 ELSE 0 END
    AS predicted_habitual_returner
FROM customer c
LEFT JOIN matches m ON m.c_customer_sk = c.c_customer_sk;
"""


def emit_pattern_sql(path: str = "pattern.sql") -> None:
    with open(path, "w") as f:
        f.write(PATTERN_SQL)
    print(f"[emit] wrote {path}")


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


def validate(sql_path: str = "pattern.sql") -> None:
    con = connect()
    with open(sql_path) as f:
        sql = f.read()
    # Drop the trailing semicolon if present so we can wrap it.
    sql = sql.rstrip().rstrip(";")
    con.execute(f"CREATE OR REPLACE TEMP VIEW pred AS {sql}")
    tp, fp, fn, tn = con.execute("""
        SELECT
          SUM(CASE WHEN l.habitual_returner=1 AND p.predicted_habitual_returner=1 THEN 1 ELSE 0 END),
          SUM(CASE WHEN l.habitual_returner=0 AND p.predicted_habitual_returner=1 THEN 1 ELSE 0 END),
          SUM(CASE WHEN l.habitual_returner=1 AND p.predicted_habitual_returner=0 THEN 1 ELSE 0 END),
          SUM(CASE WHEN l.habitual_returner=0 AND p.predicted_habitual_returner=0 THEN 1 ELSE 0 END)
        FROM habitual_returner_labels l
        JOIN pred p ON p.c_customer_sk = l.customer_sk
    """).fetchone()
    coverage = tp / TOTAL_HR
    purity = tp / (tp + fp) if (tp + fp) else 0.0
    print(f"[validate] TP={tp} FP={fp} FN={fn} TN={tn}")
    print(f"[validate] coverage = {coverage:.6f}  purity = {purity:.6f}")
    if coverage == 1.0 and purity == 1.0:
        print("[validate] PERFECT 100% coverage and purity.")
    else:
        print("[validate] Pattern does NOT reach 100% coverage and purity.")
        print(f"[validate]   coverage shortfall: {TOTAL_HR - tp} missed HRs")
        print(f"[validate]   purity shortfall:   {fp} false-positive non-HRs")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--schema", action="store_true")
    p.add_argument("--sweep-len", type=int)
    p.add_argument("--extend", action="store_true")
    p.add_argument("--extend-from", default="results/sweep_len2.json")
    p.add_argument("--extend-out", default="results/sweep_extended.json")
    p.add_argument("--combine", action="store_true")
    p.add_argument("--emit-sql", action="store_true")
    p.add_argument("--validate", action="store_true")
    p.add_argument("--all", action="store_true")
    args = p.parse_args()

    if args.schema or args.all:
        print(json.dumps({a: {"type": m["type"], "keys": list(m["keys"])}
                          for a, m in ACTIVITIES.items()}, indent=2))

    if args.sweep_len is not None:
        out = f"results/sweep_len{args.sweep_len}.json"
        results = sweep(args.sweep_len, out)
        print_top(results)

    if args.extend or args.all:
        with open(args.extend_from) as f:
            seeds = json.load(f)
        results = sweep_extensions(seeds, args.extend_out)
        print_top(results)

    if args.combine or args.all:
        combine()

    if args.emit_sql or args.all:
        emit_pattern_sql()

    if args.validate or args.all:
        validate()


if __name__ == "__main__":
    main()
