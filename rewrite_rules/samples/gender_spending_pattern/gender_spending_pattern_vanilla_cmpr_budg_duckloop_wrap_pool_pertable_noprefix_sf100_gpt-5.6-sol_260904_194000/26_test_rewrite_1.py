"""Fused rewrite of 26_test.py: all 112 candidates in ONE query (+ filter in prefix).

The fusion-wins case: each candidate is an AGGREGATE compared F vs M, so the only filters
are gender='F' / gender='M' -> 2 distinct filters shared by all. The fused query is one
scan computing {agg} FILTER(F) / FILTER(M) for every candidate (224 aggregates, but only
2 distinct filters), then unpivots to one row per candidate. Contrast 26_rewrite_1, where
each candidate added ~6 distinct filters. No top_k.

BENCHMARK RESULT (results.md): this fused query LOST to rewrite_0 (per-candidate + prefix),
17.3 s vs 11.7 s. Packing all 224 aggregate states -- incl. 84 holistic MEDIAN/STDDEV/VAR that
buffer data -- into ONE operator over 56 distinct columns is slower per row than 112 lean
sequential scans, and the single scan it saves is cheap (small materialized CTE). Aggregate
cost does NOT cancel. Fuse only when the extra aggregates are cheap, few-column, ideally
same-column/same-filter (CSE'd), AND the saved scans are expensive.
"""

import pathlib, importlib.util, duckdb

_p = pathlib.Path(__file__).with_name("26_test.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("t26", _p)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)
duckdb.connect = _real
candidates = _m.candidates
_union = _m._union
PREFIX = (
    "WITH all_sales AS (SELECT * FROM (" + _union + ") _u "
    "WHERE gender IN ('F','M') AND net_paid IS NOT NULL)"
)
_lit = lambda s: "'" + s.replace("'", "''") + "'"
_aggs = []
for i, c in enumerate(candidates):
    _aggs.append(f"{c} FILTER (WHERE gender='F') AS f_{i}")
    _aggs.append(f"{c} FILTER (WHERE gender='M') AS m_{i}")
_rows = " UNION ALL ".join(
    f"SELECT {_lit(c)} AS candidate, "
    f"100.0*(f_{i}-m_{i})/NULLIF((abs(f_{i})+abs(m_{i}))/2.0,0) AS pct_diff FROM s"
    for i, c in enumerate(candidates)
)
query = f"WITH s AS (SELECT {', '.join(_aggs)} FROM all_sales) {_rows}"
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop("{q}", q=[query], prefix=PREFIX)
