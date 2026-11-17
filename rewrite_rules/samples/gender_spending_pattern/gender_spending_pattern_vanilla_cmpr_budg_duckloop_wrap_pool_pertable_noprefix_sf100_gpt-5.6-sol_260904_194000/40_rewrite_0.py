"""Rewrite of 40.py using `prefix` — hoist the invariant all_sales join (per-pair).

40 is a PAIR sweep: for each unordered pair (attr_a, attr_b) of 54 binary attributes
(C(54,2)=1431 pairs), it groups all_sales by (attr_a, attr_b) into a 2x2 contingency and
compares F vs M net_paid distribution across the 4 cells.

Only `all_sales` (3-way UNION store/catalog/web + 4 dim joins each) is loop-invariant, so
it goes in `prefix` (materialized once) instead of being re-run for every pair. The
per-pair binned/dist/final part stays in the template. Built by splitting the original
query so the SQL is verbatim.

Note: pertable trial — under wrap_pool exact; under pertable, `prefix` triggers reservoir
sub-sampling, so avg_diff is a sample estimate (standard duckloop sweep behavior).
"""

import pathlib
import importlib.util
import duckdb

_p = pathlib.Path(__file__).with_name("40.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("orig40", _p)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)
duckdb.connect = _real
attributes = _m.attributes

_head, _tail = _m.query.split("), binned AS (", 1)
PREFIX = _head + ")"  # WITH all_sales AS ( ... )
template = (
    "WITH binned AS (" + _tail
)  # references all_sales (prefix) + {attr_a}/{attr_b}

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    template,
    prefix=PREFIX,
    attr_a=attributes,
    attr_b=attributes,
    where=lambda attr_a, attr_b: attr_a != attr_b,
    distinct=True,
    top_k=0.01,
    order_by=[("avg_diff", "desc")],
)
