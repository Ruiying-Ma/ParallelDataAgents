"""Rewrite of 52.py — all domain joins in `prefix`, loop per pair.

52 groups store_sales JOIN <table> by a within-domain column PAIR and counts DISTINCT
ss_visit_segment (FD check), one query per pair -> the join is re-run per pair.

Every pair in a domain shares the SAME store_sales JOIN <table>. There are 8 domains, so
we put all 8 joins as CTEs in the `prefix` (WITH d0 AS (...), d1 AS (...), ...); duckloop
materializes each ONCE. Then we loop PER PAIR — each query is a plain `GROUP BY a, b` over
its domain's materialized CTE (one row per pair, so top_k / order_by still rank). This does
8 joins total (once each) instead of ~393, and — unlike a big UNION-over-one-CTE — needs no
MATERIALIZED hint and never re-joins.

Pairs are emitted domain-by-domain (the original order, already CTE-grouped). Column refs
are aliased to base names inside each CTE so the pair group-bys read the flat CTE.
Exact vs 52.py under wrap_pool (no sub-sampling).
"""

import pathlib
import importlib.util
import itertools
import duckdb

_p = pathlib.Path(__file__).with_name("52.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("orig52", _p)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)
duckdb.connect = _real
domains = _m.domains

_base = lambda c: c.split(".")[-1]  # "d.d_year" -> "d_year"

# prefix: one CTE per domain (its store_sales JOIN <table>), all materialized once
_ctes, _dom_cte = [], {}
for _k, (_domain, (_columns, _join)) in enumerate(domains.items()):
    _dom_cte[_domain] = f"d{_k}"
    _cols_sql = ", ".join(f"{c} AS {_base(c)}" for c in _columns)
    _ctes.append(
        f"d{_k} AS (SELECT {_cols_sql}, ss.ss_visit_segment AS ss_visit_segment "
        f"FROM store_sales ss {_join})"
    )
PREFIX = "WITH " + ",\n".join(_ctes)

# loop per pair, domain-by-domain (original order): group its domain's CTE by (a, b)
queries = []
for _domain, (_columns, _join) in domains.items():
    cte = _dom_cte[_domain]
    for _l, _r in itertools.combinations(_columns, 2):
        lb, rb = _base(_l), _base(_r)
        queries.append(
            f"SELECT {lb} AS a, {rb} AS b, COUNT(DISTINCT ss_visit_segment) AS target_count "
            f"FROM {cte} GROUP BY {lb}, {rb}"
        )

template = """
WITH grouped AS ({query})
SELECT COUNT(*) FILTER (WHERE target_count > 1) AS violating_groups,
       MAX(target_count) AS max_target_count,
       COUNT(*) AS determinant_groups
FROM grouped
"""

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    template,
    query=queries,
    prefix=PREFIX,
    top_k=0.08,
    order_by=[
        ("violating_groups", "asc"),
        ("max_target_count", "asc"),
        ("determinant_groups", "desc"),
    ],
)
