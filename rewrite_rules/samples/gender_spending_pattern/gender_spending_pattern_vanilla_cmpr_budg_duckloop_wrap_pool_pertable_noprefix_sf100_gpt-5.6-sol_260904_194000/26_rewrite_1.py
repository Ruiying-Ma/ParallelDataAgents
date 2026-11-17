"""Fused variant of 26_rewrite_0.py — filter in prefix + fuse candidates into SELECT.

Two extra levers on top of 26_rewrite_0 (which only hoisted all_sales into prefix):

1. Push the candidate-independent filter into the prefix: the prefix holds only
   `gender IN ('F','M') AND net_paid IS NOT NULL` rows (smaller; filter applied once).

2. Fuse every candidate into ONE query's SELECT via FILTER/CASE aggregates, replacing
   the per-candidate `GROUP BY attr`. attr = ({candidate})::INTEGER takes 3 possible
   values: 1 (predicate TRUE), 0 (FALSE), NULL (predicate NULL — common here, since many
   underlying columns are nullable). For each candidate we compute, in ONE scan, the F and
   M net_paid sums for the TRUE bin and the NULL bin (the FALSE bin is derived from the
   totals), plus counts to know which bins are non-empty. Then per candidate:
       f_pct_v = 100*SF_v/T_F,  m_pct_v = 100*SM_v/T_M   for v in {true, false, null}
       avg_diff = mean over NON-EMPTY bins of |f_pct_v - m_pct_v|
       group_count = number of non-empty bins
   computed with CASE in the unpivot SELECT. Exact vs 26.py (all 3 bins handled).
   No top_k (mqo tests run the full loop).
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

_union = _m.query.split("), binned AS (", 1)[0].split("all_sales AS (", 1)[1]
PREFIX = (
    f"WITH all_sales AS (SELECT * FROM ({_union}) _u "
    f"WHERE gender IN ('F','M') AND net_paid IS NOT NULL)"
)

_lit = lambda s: "'" + s.replace("'", "''") + "'"
# globals + per-candidate TRUE-bin and NULL-bin sums/counts (FALSE bin derived from totals)
_aggs = [
    "SUM(net_paid) FILTER (WHERE gender='F') AS t_f",
    "SUM(net_paid) FILTER (WHERE gender='M') AS t_m",
    "COUNT(*) AS n",
]
for i, c in enumerate(candidates):
    _aggs += [
        f"COALESCE(SUM(net_paid) FILTER (WHERE gender='F' AND ({c})), 0) AS sft_{i}",
        f"COALESCE(SUM(net_paid) FILTER (WHERE gender='M' AND ({c})), 0) AS smt_{i}",
        f"COALESCE(SUM(net_paid) FILTER (WHERE gender='F' AND ({c}) IS NULL), 0) AS sfn_{i}",
        f"COALESCE(SUM(net_paid) FILTER (WHERE gender='M' AND ({c}) IS NULL), 0) AS smn_{i}",
        f"COUNT(*) FILTER (WHERE ({c})) AS ctt_{i}",
        f"COUNT(*) FILTER (WHERE ({c}) IS NULL) AS ctn_{i}",
    ]


def _unpivot(i, c):
    # bin diffs (true / false / null); false = totals - true - null
    dt = f"abs(100.0*sft_{i}/t_f - 100.0*smt_{i}/t_m)"
    df = f"abs(100.0*(t_f-sft_{i}-sfn_{i})/t_f - 100.0*(t_m-smt_{i}-smn_{i})/t_m)"
    dn = f"abs(100.0*sfn_{i}/t_f - 100.0*smn_{i}/t_m)"
    pt, pf, pn = (
        f"(ctt_{i}>0)::INT",
        f"((n-ctt_{i}-ctn_{i})>0)::INT",
        f"(ctn_{i}>0)::INT",
    )
    k = f"({pt}+{pf}+{pn})"
    avg = f"({pt}*{dt} + {pf}*{df} + {pn}*{dn}) / {k}"
    return (
        f"SELECT {_lit(c)} AS candidate, {avg} AS avg_diff, {k} AS group_count FROM s"
    )


query = f"WITH s AS (SELECT {', '.join(_aggs)} FROM all_sales) " + " UNION ALL ".join(
    _unpivot(i, c) for i, c in enumerate(candidates)
)

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop("{q}", q=[query], prefix=PREFIX)
