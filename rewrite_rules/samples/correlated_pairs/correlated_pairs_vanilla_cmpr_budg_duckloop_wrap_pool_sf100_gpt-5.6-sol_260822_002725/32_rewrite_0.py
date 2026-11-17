"""Fused rewrite of 32.py.

Original: one loop query per (x, y) pair -> N scans, each re-running the JOIN.
Here every candidate is a JOIN (sales table ⋈ product / campaign / client_profile
/ household_profile / outlet / return). Candidates that share the same
`FROM ... JOIN ... ON ...` differ only in x (a sales measure) and y (a joined
column). So group by the JOIN clause and fuse (R1 within a join; R6 across joins):
one query per join, the JOIN executed ONCE (a 1-row aggregate CTE), unpivoted to
one row per pair via UNION ALL -- same output schema (pair, n_pairs, abs_pearson),
so top_k / order_by are unchanged. `count(*) FILTER (both NOT NULL)` -> regr_count;
the null filter is dropped (corr / regr_count skip nulls).
"""

import re
import pathlib
import importlib.util
import duckdb

# reuse candidate_sql from the original (stub the DB so its loop doesn't run on import)
_p = pathlib.Path(__file__).with_name("32.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("orig32", _p)
_orig = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_orig)
duckdb.connect = _real
candidate_sql = _orig.candidate_sql

# split each candidate "EXPR_X AS x, EXPR_Y AS y FROM <join>" -> (from, xexpr, yexpr)
_pat = re.compile(r"^(?P<x>.*?) AS x,\s*(?P<y>.*?) AS y\s+(?P<from>FROM .*)$", re.S)


def _col(expr):  # "s.mor_quantity::DOUBLE" -> "mor_quantity"
    return expr.split("::")[0].split(".")[-1].strip()


groups = {}  # from_clause -> list of (xexpr, yexpr, label)
for cand in candidate_sql:
    m = _pat.match(cand.strip())
    x, y, frm = m.group("x").strip(), m.group("y").strip(), m.group("from").strip()
    groups.setdefault(frm, []).append((x, y, f"{_col(x)}|{_col(y)}"))

queries = []
for frm, pairs in groups.items():
    aggs = ", ".join(
        f"regr_count({y}, {x}) AS n_{i}, abs(corr({x}, {y})) AS r_{i}"
        for i, (x, y, _) in enumerate(pairs)
    )
    rows = " UNION ALL ".join(
        f"SELECT '{lab}' AS pair, n_{i} AS n_pairs, r_{i} AS abs_pearson FROM a"
        for i, (_, _, lab) in enumerate(pairs)
    )
    queries.append(f"WITH a AS (SELECT {aggs} {frm}) {rows}")

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)
con.loop(
    "{q}",
    q=queries,
    top_k=0.05,
    order_by=[("abs_pearson", "desc"), ("n_pairs", "desc")],
)
