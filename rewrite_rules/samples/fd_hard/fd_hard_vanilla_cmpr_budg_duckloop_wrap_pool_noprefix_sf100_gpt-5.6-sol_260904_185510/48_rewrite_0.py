"""Rewrite of 48.py using `prefix`.

48 is a real FD check (NOT degenerate like 36): for each candidate {third}, it
groups by (d_dow, i_size, {third}) and counts DISTINCT ss_visit_segment per group,
then reports violating_groups / max_targets_per_group / determinant_groups. The
grouped aggregation is genuine, so it is kept as-is.

The only loop-invariant part is the 10-table join, so it goes in `prefix`: duckloop
materializes it ONCE and each candidate groups that materialized table, instead of
re-running the join 71 times.

Candidates are EXPRESSIONS over aliased columns (e.g. "ss.ss_quantity // 2",
"(d.d_year - c.c_birth_year)"). The materialized prefix is a flat table, so we
strip the table-alias prefixes ("ss." etc.) and project exactly the base columns
each candidate references (plus the group keys d_dow, i_size and the target
ss_visit_segment). Results are exact under wrap_pool (no sub-sampling).
"""

import re
import pathlib
import importlib.util
import duckdb

# reuse the candidate list from the original (stub the DB so its loop doesn't run on import)
_p = pathlib.Path(__file__).with_name("48.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("orig48", _p)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)
duckdb.connect = _real
third_candidates = _m.third_candidates

_REF = re.compile(r"\b([a-z]+)\.([a-z_]\w+)")  # matches alias.column


def _strip(expr):  # "ss.ss_quantity // 2" -> "ss_quantity // 2"
    return _REF.sub(r"\2", expr)


# base column -> its source alias, gathered from every candidate + the fixed keys
_src = {"d_dow": "d", "i_size": "i", "ss_visit_segment": "ss"}
for _c in third_candidates:
    for _alias, _col in _REF.findall(_c):
        _src[_col] = _alias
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

# candidates rewritten to reference the flat `joined` table (aliases stripped)
third_stripped = [_strip(c) for c in third_candidates]

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)
con.loop(
    """
    SELECT
        COUNT(*) FILTER (WHERE target_count > 1) AS violating_groups,
        MAX(target_count) AS max_targets_per_group,
        COUNT(*) AS determinant_groups
    FROM (
        SELECT COUNT(DISTINCT ss_visit_segment) AS target_count
        FROM joined
        GROUP BY d_dow, i_size, {third}
    ) candidate_groups
    """,
    prefix=PREFIX,
    third=third_stripped,
    top_k=0.12,
    order_by=[("violating_groups", "asc"), ("max_targets_per_group", "asc")],
)
