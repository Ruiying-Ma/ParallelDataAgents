"""Fused rewrite of 24.py.

Original: one loop query per column pair -> N scans (one per pair).
Rewrite : one query per TABLE. Pairs within a table share the scan (R1
aggregate fusion); different tables can't (R6 structural). Each table is
scanned ONCE (a 1-row aggregate CTE; DuckDB materializes the multiply-
referenced CTE itself), then unpivoted to one row per pair via UNION ALL over
that single row -- so the output schema (pair, n_pairs, abs_pearson) and the
top_k / order_by ranking are unchanged.
`count(*) FILTER (both NOT NULL)` becomes `regr_count`; the null filter is
dropped (corr / regr_count skip nulls).
"""

import itertools
import pathlib
import importlib.util
import duckdb

# reuse the table->columns map from the original (stub the DB so its loop
# does not run on import)
_p = pathlib.Path(__file__).with_name("24.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("orig24", _p)
_orig = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_orig)
duckdb.connect = _real
groups = _orig.groups

queries = []
for table, cols in groups.items():
    pairs = list(itertools.combinations(cols, 2))
    aggs = ", ".join(
        f"regr_count({r}::DOUBLE, {l}::DOUBLE) AS n_{i}, "
        f"abs(corr({l}::DOUBLE, {r}::DOUBLE)) AS r_{i}"
        for i, (l, r) in enumerate(pairs)
    )
    rows = " UNION ALL ".join(
        f"SELECT '{l}|{r}' AS pair, n_{i} AS n_pairs, r_{i} AS abs_pearson FROM a"
        for i, (l, r) in enumerate(pairs)
    )
    queries.append(f"WITH a AS (SELECT {aggs} FROM {table}) {rows}")

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)
con.loop(
    "{q}",
    q=queries,
    top_k=0.1,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
