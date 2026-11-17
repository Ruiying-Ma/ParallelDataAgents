#!/usr/bin/env python3
"""Accuracy of the N-sampling loop optimization vs the exhaustive estimate.

Builds a heterogeneous fd_hard-style sweep (one survivor per determinant
candidate; group-column sets range from tiny/no-spill to the 14-col spiller),
then compares:
  * EXHAUSTIVE:  est = Σ per_q[i] · (Ef_i/Es_i)            (EXPLAIN every survivor)
  * 5-SAMPLED:   est = mean(Ef_i/Es_i over 5 random) · Σ per_q[i]

Full DB (base_sf100) is only EXPLAINed. Reuses the leftover sf100 wrap sample.
"""
import sys, time, math, json, random, statistics
from pathlib import Path

REPO = Path.home() / "ParallelAgents"
sys.path.insert(0, str(REPO / "tasks"))
sys.path.insert(0, str(REPO / "duckloop_variants" / "loop_sample_db" / "wrap"))
import duckdb
import _plan_cost as pc
import _sample_db_common as common

BASE = str(REPO / "tpcds" / "databases" / "base_sf100.duckdb")
SAMPLE = str(REPO / "tasks" / "fd_hard" / "trials"
             / "fd_hard_vanilla_cmpr_budg_duckloop_wrap_sf100_gpt-5.5_260718_020112"
             / "db.sample.duckdb")
TABLES = ["store_sales", "item", "date_dim", "customer"]

old = json.loads(Path(SAMPLE + ".sizes.json").read_text())
sconn = duckdb.connect(SAMPLE, read_only=True)
sconn.execute("PRAGMA memory_limit='8GB'"); sconn.execute("PRAGMA threads=4")
fconn = duckdb.connect(BASE, read_only=True)
fconn.execute("PRAGMA memory_limit='8GB'"); fconn.execute("PRAGMA threads=4")
budget = pc.effective_budget(sconn)

ndv, width = {}, {}
for t in TABLES:
    cols = [r[0] for r in sconn.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema='main' "
        "AND table_name=? ORDER BY ordinal_position", [t]).fetchall()]
    proj = ", ".join(f'approx_count_distinct("{c}")' for c in cols)
    row = sconn.execute(f'SELECT {proj} FROM main."{t}"').fetchone()
    ndv[t] = {c: int(v or 0) for c, v in zip(cols, row)}
    types = {r[0]: r[1] for r in sconn.execute(
        "SELECT column_name,data_type FROM information_schema.columns "
        "WHERE table_schema='main' AND table_name=?", [t]).fetchall()}
    width[t] = {c: common._type_width_bytes(sconn, t, c, types.get(c)) for c in cols}
ndv_s = ndv_f = pc._flatten(ndv); w = pc._flatten(width)

# ── build base (store_sales + dimension attrs) and materialize it on the sample ──
CTE_BODY = ("SELECT ss.ss_ticket_number, ss.ss_quantity, ss.ss_wholesale_cost, "
            "ss.ss_list_price, ss.ss_sales_price, ss.ss_ext_discount_amt, "
            "ss.ss_ext_sales_price, ss.ss_ext_wholesale_cost, ss.ss_ext_list_price, "
            "ss.ss_ext_tax, ss.ss_coupon_amt, ss.ss_net_paid, ss.ss_net_paid_inc_tax, "
            "ss.ss_net_profit, i.i_product_name, i.i_size, d.d_day_name, c.c_birth_country "
            "FROM store_sales ss "
            "LEFT JOIN item i ON ss.ss_item_sk=i.i_item_sk "
            "LEFT JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk "
            "LEFT JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk")
sconn.execute(f"CREATE OR REPLACE TEMP TABLE base AS {CTE_BODY}")
ef_mat = pc.plan_cost(pc.explain_tree(fconn, CTE_BODY), [], ndv_f, w, None, 0, budget)

# ── survivor candidates: a mix of low-card (no spill) and high-card (spill) ──
CANDIDATES = [
    ["d_day_name"],
    ["i_size"],
    ["c_birth_country"],
    ["i_product_name"],
    ["d_day_name", "i_size"],
    ["d_day_name", "i_size", "c_birth_country"],
    ["ss_list_price", "ss_sales_price"],
    ["i_product_name", "ss_quantity", "ss_sales_price", "ss_ext_list_price"],
    ["ss_net_paid", "ss_net_paid_inc_tax", "ss_net_profit", "ss_ext_tax", "ss_coupon_amt"],
    ["i_product_name", "ss_quantity", "ss_wholesale_cost", "ss_list_price",
     "ss_sales_price", "ss_ext_discount_amt", "ss_ext_sales_price",
     "ss_ext_wholesale_cost", "ss_ext_list_price", "ss_ext_tax", "ss_coupon_amt",
     "ss_net_paid", "ss_net_paid_inc_tax", "ss_net_profit"],
]
def part(cols):
    g = ", ".join(cols)
    return (f"SELECT COUNT(*) FROM (SELECT {g} FROM base GROUP BY {g} "
            f"HAVING COUNT(DISTINCT ss_ticket_number) > 1) v")

parts = [part(c) for c in CANDIDATES]
per_q, ratios = {}, {}
print(f"{'#':>2} {'ncols':>5} {'per_q(ms)':>9} {'ratio Ef/Es':>13}  group-cols")
print("-" * 78)
for i, (cols, p) in enumerate(zip(CANDIDATES, parts)):
    t0 = time.perf_counter(); sconn.execute(p).fetchall(); per_q[i] = time.perf_counter() - t0
    gcols = pc.group_columns(sconn, p); dcol = pc.distinct_agg_column(sconn, p)
    es = pc.plan_cost(pc.explain_tree(sconn, p), gcols, ndv_s, w, dcol, ndv_s.get(dcol, 0), budget)
    inlined = f"WITH base AS ({CTE_BODY}) {p}"
    ef = max(pc.plan_cost(pc.explain_tree(fconn, inlined), gcols, ndv_f, w, dcol,
                          ndv_f.get(dcol, 0), budget) - ef_mat, 1.0)
    ratios[i] = ef / es
    print(f"{i:>2} {len(cols):>5} {per_q[i]*1000:>9.1f} {ratios[i]:>13,.1f}  {','.join(cols)[:44]}")

survivors = list(range(len(CANDIDATES)))
sum_pq = sum(per_q.values())
exhaustive = sum(per_q[i] * ratios[i] for i in survivors)
print("\n" + "=" * 78)
print(f"EXHAUSTIVE est_query = Σ per_q·ratio = {exhaustive:.1f}s = {exhaustive/60:.2f} min")

trials = []
for t in range(200):
    s = random.sample(survivors, 5)
    avg_scale = sum(ratios[i] for i in s) / 5
    trials.append(avg_scale * sum_pq)
trials.sort()
mean = statistics.mean(trials); med = statistics.median(trials)
p10, p90 = trials[int(0.1 * len(trials))], trials[int(0.9 * len(trials))]
print(f"5-SAMPLED  est_query (200 random draws):")
print(f"   mean   = {mean:.1f}s ({mean/60:.2f} min)   rel.err vs exhaustive = {(mean-exhaustive)/exhaustive*100:+.0f}%")
print(f"   median = {med:.1f}s ({med/60:.2f} min)")
print(f"   p10..p90 = {p10:.1f}..{p90:.1f}s  ({p10/60:.2f}..{p90/60:.2f} min)")
print(f"   min..max = {trials[0]:.1f}..{trials[-1]:.1f}s")
