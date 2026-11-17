"""Hierarchy-fused variant of 48_rewrite_0.py — pushes fusion further.

Many candidates form a vertical hierarchy: they are coarsenings of the SAME base
value, e.g.  ss_quantity, ss_quantity//2, ss_quantity//5, ...  or
CAST(ss_sales_price AS INTEGER), CAST(ss_sales_price//5 AS INTEGER), ...
Every coarser level is a function of the base, so all levels of a group can be
computed from ONE fine relation.

Per hierarchy group:
  * reduce the (prefix-materialized) join ONCE to the finest distinct tuples
    R = DISTINCT(d_dow, i_size, <base columns>, ss_visit_segment)  -- one scan,
  * then each level's FD metrics (group by (d_dow, i_size, level) + COUNT(DISTINCT
    segment)) are computed from R (a CTE materialized once), fused into ONE query
    via UNION ALL over the levels.
So a k-level hierarchy costs one scan of `joined` (to build R) + k small group-bys
over R, instead of k full scans. Biggest win for low-cardinality bases (small R).
Singletons (no hierarchy) group `joined` directly.

Exact vs 48.py / 48_rewrite_0.py (wrap_pool: no sub-sampling). Uses the same flat
`prefix` join (aliases stripped) as 48_rewrite_0.
"""

import re
import pathlib
import importlib.util
import duckdb

_p = pathlib.Path(__file__).with_name("48.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("orig48", _p)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)
duckdb.connect = _real
third_candidates = _m.third_candidates

_REF = re.compile(r"\b([a-z]+)\.([a-z_]\w+)")  # alias.column
_strip = lambda e: _REF.sub(r"\2", e)  # "ss.ss_quantity//2" -> "ss_quantity//2"
_KW = {"cast", "as", "integer"}


def _fully_wrapped(e):
    """True if a leading '(' matches the trailing ')' (so they can be stripped)."""
    if not (e.startswith("(") and e.endswith(")")):
        return False
    depth = 0
    for i, ch in enumerate(e):
        depth += (ch == "(") - (ch == ")")
        if depth == 0:
            return i == len(e) - 1
    return False


def _base_of(stripped):
    """Core base expression of a candidate: repeatedly drop a CAST(...) wrapper, a
    trailing `// k`, and fully-wrapping outer parens (in any order/nesting) until
    stable, e.g. '((d_year - c_birth_year) // 5)' -> 'd_year - c_birth_year'."""
    e = stripped.strip()
    changed = True
    while changed:
        changed = False
        m = re.fullmatch(r"CAST\((.*) AS INTEGER\)", e)
        if m:
            e = m.group(1).strip()
            changed = True
        e2 = re.sub(r"\s*//\s*\d+\s*$", "", e).strip()
        if e2 != e:
            e, changed = e2, True
        if _fully_wrapped(e):
            e, changed = e[1:-1].strip(), True
    return e


def _cols(expr):  # column identifiers in an expression
    return [t for t in re.findall(r"[a-z][a-z0-9_]*", expr) if t not in _KW]


# ── prefix: the flat 10-table join (aliases stripped), materialized once ──
_src = {"d_dow": "d", "i_size": "i", "ss_visit_segment": "ss"}
for _c in third_candidates:
    for _a, _col in _REF.findall(_c):
        _src[_col] = _a
_proj = ",\n           ".join(f"{a}.{col} AS {col}" for col, a in _src.items())
PREFIX = f"""
WITH joined AS (
    SELECT {_proj}
    FROM store_sales ss
    LEFT JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
    LEFT JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
    LEFT JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = ss.ss_sold_time_sk
    LEFT JOIN item i ON i.i_item_sk = ss.ss_item_sk
    LEFT JOIN store s ON s.s_store_sk = ss.ss_store_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
)
"""

# ── group candidates by hierarchy base (order-preserving) ──
_groups = {}
for _orig in third_candidates:
    _groups.setdefault(_base_of(_strip(_orig)), []).append(_orig)


def _metric(level_expr, source):
    """One level's FD metrics as a SELECT, over `source` (joined or R)."""
    return (
        f"SELECT COUNT(*) FILTER (WHERE tc > 1) AS violating_groups, "
        f"MAX(tc) AS max_targets_per_group, COUNT(*) AS determinant_groups "
        f"FROM (SELECT COUNT(DISTINCT ss_visit_segment) AS tc "
        f"FROM {source} GROUP BY d_dow, i_size, {level_expr})"
    )


queries = []
for base, members in _groups.items():
    if len(members) == 1:  # singleton: group joined directly
        c = members[0]
        lvl = _strip(c)
        queries.append(
            f"SELECT '{c}' AS candidate, m.* FROM ({_metric(lvl, 'joined')}) m"
        )
        continue
    base_cols = ", ".join(dict.fromkeys(_cols(base)))  # underlying columns of the base
    r = (
        f"WITH R AS (SELECT DISTINCT d_dow, i_size, {base_cols}, ss_visit_segment "
        f"FROM joined)"
    )
    parts = [
        f"SELECT '{c}' AS candidate, m.* FROM ({_metric(_strip(c), 'R')}) m"
        for c in members
    ]
    queries.append(r + "\n" + "\nUNION ALL\n".join(parts))

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)
con.loop("{q}", q=queries, prefix=PREFIX)
