"""Variant of 26.py designed so #candidates >> #distinct_filters (the fusion-wins case).

Unlike 26.py — where each candidate is a different BINNING (so more candidates -> more
distinct filters) — here we sweep the AGGREGATE, not the filter: for each candidate
(a measure x an agg function) we compare its F vs M value. The only filters are
gender='F' and gender='M', SHARED by every candidate.

  #candidates      = 14 measures x 8 aggs = 112
  #distinct_filters = 2  (gender='F', gender='M')      -> 112 / 2 = 56x  (> 10x)

So a fused rewrite (all candidates in one query) would add ~112 aggregates but only 2
distinct filters — and same-filter aggregates are almost free — so here fusion should WIN
(1 scan + 2 filters + many cheap aggs) vs the per-candidate sweep (56 scans). This is the
mirror image of 26.py, where each candidate added ~6 distinct filters and fusion lost.

Written in 26.py's style: all_sales inline, loop over `candidate`. (all_sales reused from
26.py to avoid re-pasting the 3-way UNION.)
"""

import pathlib
import importlib.util
import duckdb

# reuse the all_sales UNION from 26.py
_p = pathlib.Path(__file__).with_name("26.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("orig26", _p)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)
duckdb.connect = _real
_union = _m.query.split("), binned AS (", 1)[0].split("all_sales AS (", 1)[1]

measures = [
    "net_paid",
    "quantity",
    "list_price",
    "sales_price",
    "discount_amt",
    "coupon_amt",
    "current_price",
    "wholesale_cost",
    "purchase_estimate",
    "dep_count",
    "dep_employed_count",
    "dep_college_count",
    "household_dep_count",
    "vehicle_count",
]
aggs = ["SUM", "AVG", "MIN", "MAX", "COUNT", "STDDEV_POP", "VAR_POP", "MEDIAN"]
candidates = [f"{a}({m})" for m in measures for a in aggs]  # 112 candidates

# each candidate is an aggregate; the ONLY filters are gender='F' / gender='M'
query = (
    "WITH all_sales AS (" + _union + ")\n"
    "SELECT 100.0 * (fv - mv) / NULLIF((abs(fv) + abs(mv)) / 2.0, 0) AS pct_diff\n"
    "FROM (\n"
    "    SELECT {candidate} FILTER (WHERE gender='F') AS fv,\n"
    "           {candidate} FILTER (WHERE gender='M') AS mv\n"
    "    FROM all_sales WHERE gender IN ('F','M') AND net_paid IS NOT NULL\n"
    ") x"
)

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    query,
    candidate=candidates,
    top_k=0.10,
    order_by=[("pct_diff", "desc")],
)
