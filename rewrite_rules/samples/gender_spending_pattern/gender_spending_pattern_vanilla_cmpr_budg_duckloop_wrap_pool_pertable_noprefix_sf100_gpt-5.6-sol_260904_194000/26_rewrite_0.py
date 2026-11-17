"""Rewrite of 26.py using `prefix` — hoist the invariant all_sales join.

The metric per candidate: bin all_sales rows by ({candidate})::INTEGER, then compare
F vs M net_paid distribution across the bins (avg_diff = AVG |f_pct - m_pct|).

Only `all_sales` is loop-invariant — a 3-way UNION (store/catalog/web) with 6 dim
joins each — and the original re-runs it for every candidate. So it goes in `prefix`
(materialized once); the per-candidate `binned`/`dist`/final part stays in the template
and reads the materialized `all_sales`. We build both by splitting the original query,
so the SQL is verbatim (no transcription drift).

Note: this is the pertable trial. Under wrap_pool the result is exact; under the
pertable variant, `prefix` triggers reservoir sub-sampling, so avg_diff becomes a
sample estimate (standard duckloop sweep behavior).
"""

import pathlib
import importlib.util
import duckdb

_p = pathlib.Path(__file__).with_name("26.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("orig26", _p)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)
duckdb.connect = _real
candidates = _m.candidates

# split the original query: all_sales (invariant -> prefix) | binned/dist/final (template)
_head, _tail = _m.query.split("), binned AS (", 1)
PREFIX = _head + ")"  # WITH all_sales AS ( ... )
template = "WITH binned AS (" + _tail  # references all_sales (prefix) + {candidate}

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    template,
    prefix=PREFIX,
    candidate=candidates,
    top_k=0.10,
    order_by=[("avg_diff", "desc")],
)
