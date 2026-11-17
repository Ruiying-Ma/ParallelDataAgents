#!/usr/bin/env python3
"""On-VM test of the wrap plan-cost estimator against the REAL base_sf100.

Reuses the leftover fd_hard/sf100/wrap SAMPLE database. Each query is executed
only on the SAMPLE (to measure ts); the full database (base_sf100) is only
EXPLAINed (physical plan, no scan) and never executed. ss_visit_segment (a
task-injected column absent from base_sf100) is replaced by ss_ticket_number.

Sizing inputs:
  * full / sample ROW COUNTS  -> the leftover sample's existing sidecar (exact).
  * per-column NDV + width     -> measured on the SAMPLE (cheap). Used as the
    full-side NDV too: high-cardinality group keys are input-capped on the full
    side anyway (G = min(prodNDV, input) = input), and low-cardinality keys
    saturate in the sample, so the sample NDV is a sound proxy — and avoids a
    288M-row scan of the full table.
"""
import sys, time, math, json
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
full_counts, sample_counts = old["full"], old["sample"]
print(f"reusing sample: {SAMPLE}")
print(f"store_sales rows -> sample={sample_counts.get('store_sales'):,}  "
      f"full={full_counts.get('store_sales'):,}\n")

sconn = duckdb.connect(SAMPLE, read_only=True)
sconn.execute("PRAGMA memory_limit='8GB'"); sconn.execute("PRAGMA threads=4")
fconn = duckdb.connect(BASE, read_only=True)
fconn.execute("PRAGMA memory_limit='8GB'"); fconn.execute("PRAGMA threads=4")
budget = pc.effective_budget(sconn)
print(f"budget = memory_limit/threads = {budget/1024**3:.2f} GiB")

# per-column NDV + width from the SAMPLE (cheap); reused as full-side NDV proxy.
ndv, width = {}, {}
for t in TABLES:
    cols = [r[0] for r in sconn.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema='main' AND table_name=? ORDER BY ordinal_position",
        [t]).fetchall()]
    proj = ", ".join(f'approx_count_distinct("{c}")' for c in cols)
    row = sconn.execute(f'SELECT {proj} FROM main."{t}"').fetchone()
    ndv[t] = {c: int(v or 0) for c, v in zip(cols, row)}
    types = {r[0]: r[1] for r in sconn.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema='main' AND table_name=?", [t]).fetchall()}
    width[t] = {c: common._type_width_bytes(sconn, t, c, types.get(c)) for c in cols}

sizes = {"full": full_counts, "sample": sample_counts,
         "full_ndv": ndv, "sample_ndv": ndv, "width": width}
ndv_f = pc._flatten(sizes["full_ndv"]); w = pc._flatten(sizes["width"])
print()


def gb_state(tree, gcols, dcol):
    node = [None]
    def find(n):
        if isinstance(n, list):
            for x in n: find(x)
            return
        if not isinstance(n, dict): return
        if (n.get("name") or "").strip().upper() in ("HASH_GROUP_BY", "DISTINCT"):
            node[0] = n
        for v in n.values(): find(v)
    find(tree)
    if not node[0]: return None
    ch = [pc._card(c) for c in (node[0].get("children") or [])
          if isinstance(c, dict) and pc._card(c) is not None]
    inp = sum(ch) if ch else pc._card(node[0])
    prod = 1
    for c in gcols: prod *= max(ndv_f.get(c, 1), 1)
    G = max(min(prod, inp), 1)
    keyw = sum(w.get(c, 8) for c in gcols)
    dw = w.get(dcol, 8) if dcol else 0
    pgd = min(ndv_f.get(dcol, 0), max(inp / G, 1)) if dcol else 0
    grw = keyw + pgd * dw
    ws = G * grw
    return dict(input=inp, G=G, grw=grw, ws_gib=ws / 1024**3,
                passes=math.ceil(ws / budget) if ws > budget else 0, spill=ws > budget)


def report(label, q):
    print("=" * 74); print(label); print("=" * 74)
    t0 = time.perf_counter(); sconn.execute(q).fetchall(); ts = time.perf_counter() - t0
    gcols = pc.group_columns(sconn, q); dcol = pc.distinct_agg_column(sconn, q)
    es = pc.plan_cost(pc.explain_tree(sconn, q), gcols, pc._flatten(sizes["sample_ndv"]),
                      w, dcol, pc._flatten(sizes["sample_ndv"]).get(dcol, 0), budget)
    tree_f = pc.explain_tree(fconn, q)
    ef = pc.plan_cost(tree_f, gcols, ndv_f, w, dcol, ndv_f.get(dcol, 0), budget)
    tf = pc.estimate_exec_time(sconn, fconn, q, ts, sizes, budget)
    st = gb_state(tree_f, gcols, dcol)
    prod_f = 1
    for c in gcols: prod_f *= max(ndv_f.get(c, 1), 1)
    print(f"  sample time ts        = {ts*1000:.1f} ms")
    print(f"  group cols ({len(gcols):>2})        = {gcols}")
    print(f"  distinct col          = {dcol}")
    print(f"  prod NDV              = {prod_f:,}")
    if st:
        print(f"  full group-by input   = {st['input']:,}")
        print(f"  full group count G    = {st['G']:,}   (= min(prodNDV, input))")
        print(f"  group row width       = {st['grw']:.0f} bytes")
        print(f"  full agg working set  = {st['ws_gib']:.2f} GiB   -> "
              f"{'SPILL (passes=%d)' % st['passes'] if st['spill'] else 'fits in budget'}")
    print(f"  Es={es:,.0f}  Ef={ef:,.0f}  ratio Ef/Es={ef/es:,.1f}")
    print(f"  >>> ESTIMATED FULL TIME = {tf:.1f}s = {tf/60:.2f} min = {tf/3600:.3f} hr\n")


report("Q_SPILL  (#124-like: 14-col GROUP BY over store_sales LEFT JOIN item)", """
SELECT COUNT(*) AS violating_groups FROM (
  SELECT i.i_product_name, ss.ss_quantity, ss.ss_wholesale_cost, ss.ss_list_price,
         ss.ss_sales_price, ss.ss_ext_discount_amt, ss.ss_ext_sales_price,
         ss.ss_ext_wholesale_cost, ss.ss_ext_list_price, ss.ss_ext_tax,
         ss.ss_coupon_amt, ss.ss_net_paid, ss.ss_net_paid_inc_tax, ss.ss_net_profit
  FROM store_sales ss LEFT JOIN item i ON ss.ss_item_sk = i.i_item_sk
  GROUP BY i.i_product_name, ss.ss_quantity, ss.ss_wholesale_cost, ss.ss_list_price,
           ss.ss_sales_price, ss.ss_ext_discount_amt, ss.ss_ext_sales_price,
           ss.ss_ext_wholesale_cost, ss.ss_ext_list_price, ss.ss_ext_tax,
           ss.ss_coupon_amt, ss.ss_net_paid, ss.ss_net_paid_inc_tax, ss.ss_net_profit
  HAVING COUNT(DISTINCT ss.ss_ticket_number) > 1
) v
""")

report("Q_OK     (ground-truth: 3-col GROUP BY over ss JOIN date_dim,item,customer)", """
SELECT COUNT(*) AS violating_groups FROM (
  SELECT d.d_day_name, i.i_size, c.c_birth_country
  FROM store_sales ss
    JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
    JOIN item i ON ss.ss_item_sk = i.i_item_sk
    JOIN customer c ON ss.ss_customer_sk = c.c_customer_sk
  GROUP BY d.d_day_name, i.i_size, c.c_birth_country
  HAVING COUNT(DISTINCT ss.ss_ticket_number) > 1
) v
""")
