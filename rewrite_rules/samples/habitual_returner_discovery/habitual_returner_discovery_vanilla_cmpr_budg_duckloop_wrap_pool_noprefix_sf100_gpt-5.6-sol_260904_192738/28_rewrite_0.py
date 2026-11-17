"""Rewrite of 28.py — collapse each many-to-many temporal join into a semi-join
against a pre-aggregated MAX(date) CTE, all hoisted into `prefix`.

Each candidate finds DISTINCT customers who did activity L, then (later) activity R,
linked by a shared role value:

    SELECT DISTINCT e1.cust FROM L e1 JOIN R e2 ON e1.lc = e2.rc AND e1.ld < e2.rd

Because we only keep DISTINCT customers, all that matters is whether a LATER R exists
for e1's role value -- not how many. So the entire R side collapses to one row per role
value carrying its latest date:

    r(k, maxd) = SELECT rc AS k, MAX(rd) AS maxd FROM R GROUP BY rc

and the candidate becomes an equivalent semi-join (exact -- max(rd) > e1.ld iff some
matching e2 has rd > e1.ld; NULL keys/dates drop identically):

    SELECT DISTINCT e1.cust FROM L e1 JOIN r ON e1.lc = r.k AND e1.ld < r.maxd

There are 524 candidates but only 72 distinct (R, rc) right-keys, so we build those 72
max-date CTEs ONCE in `prefix` (duckloop materializes each as a table) and every
candidate reuses them. This kills BOTH the many-to-many row blowup and the repeated
right-fact scans: 72 group-by scans total + 524 cheap semi-joins, vs 524 full
fact-x-fact joins. The metric wrapper (labels join, coverage/purity) is unchanged.

Rewrite rules: R5 (hoist loop-invariant work into prefix) + an existence/semi-join
rewrite (many-to-many EXISTS-later -> GROUP BY max(date)). Exact vs 28.py under wrap_pool.
"""

import pathlib
import importlib.util
import duckdb

_p = pathlib.Path(__file__).with_name("28.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("orig28", _p)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)
duckdb.connect = _real
activities = _m.activities

# prefix: one MAX(date) CTE per distinct (right_table, right_col), materialized once
_cte_name = {}
_ctes = []
for _a in activities.values():
    for _cols in _a["roles"].values():
        for _c in _cols:
            key = (_a["table"], _c)
            if key in _cte_name:
                continue
            nm = f"r{len(_cte_name)}"
            _cte_name[key] = nm
            _ctes.append(
                f"{nm} AS (SELECT {_c} AS k, MAX({_a['date']}) AS maxd "
                f"FROM {_a['table']} GROUP BY {_c})"
            )
PREFIX = "WITH " + ",\n".join(_ctes)

# queries: same enumeration as 28.py, each a semi-join against its right-key CTE
candidates = []
for _ln, _l in activities.items():
    for _rn, _r in activities.items():
        for _role in sorted(set(_l["roles"]) & set(_r["roles"])):
            for _lc in _l["roles"][_role]:
                for _rc in _r["roles"][_role]:
                    _nm = _cte_name[(_r["table"], _rc)]
                    candidates.append(
                        f"SELECT DISTINCT e1.{_l['customer']} AS customer_sk "
                        f"FROM {_l['table']} e1 JOIN {_nm} r "
                        f"ON e1.{_lc} = r.k AND e1.{_l['date']} < r.maxd"
                    )

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    """
WITH matched AS ({pattern})
SELECT
    count(*) FILTER (WHERE l.habitual_returner = 1) AS matched_positive,
    count(*) FILTER (WHERE l.habitual_returner = 0) AS matched_negative,
    count(*) AS matched_total,
    count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE
      / (SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner = 1) AS coverage,
    avg(l.habitual_returner)::DOUBLE AS purity
FROM matched m
JOIN habitual_returner_labels l USING (customer_sk)
""",
    pattern=candidates,
    prefix=PREFIX,
    top_k=0.03,
    order_by=[("matched_negative", "asc"), ("coverage", "desc"), ("purity", "desc")],
)
