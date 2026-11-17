"""Rewrite of 60.py using `prefix` — same rule as 48_rewrite_0, applied to a PAIR sweep.

60 is an FD check over candidate PAIRS: for each unordered pair (left, right) of the
39 candidates (C(39,2) = 741 pairs), group by (left, right) and count DISTINCT
ss_visit_segment, then report violating_groups / max_targets_per_group / determinant_groups.

Only the 9-table join is loop-invariant, so it goes in `prefix` (materialized once
instead of re-run for each of the 741 pairs). Candidates are expressions over aliased
columns, so we flatten the join and strip aliases (as in 48_rewrite_0). The template
just groups the materialized `joined` by (left, right). Exact under wrap_pool (no
sub-sampling).
"""

import re
import pathlib
import importlib.util
import duckdb

_p = pathlib.Path(__file__).with_name("60.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("orig60", _p)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)
duckdb.connect = _real
candidates = _m.candidates

_REF = re.compile(r"\b([a-z]+)\.([a-z_]\w+)")  # alias.column
_strip = lambda e: _REF.sub(r"\2", e)  # "ss.ss_quantity // 10" -> "ss_quantity // 10"

# base column -> source alias, from every candidate + the target
_src = {"ss_visit_segment": "ss"}
for _c in candidates:
    for _a, _col in _REF.findall(_c):
        _src[_col] = _a
_proj = ",\n           ".join(f"{a}.{col} AS {col}" for col, a in _src.items())

# prefix: 60's 9-table join (no promotion), materialized once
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
)
"""

# candidates rewritten to reference the flat `joined` table (aliases stripped)
stripped = [_strip(c) for c in candidates]

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)
con.loop(
    """
    SELECT COUNT(*) FILTER (WHERE target_count > 1) AS violating_groups,
           MAX(target_count) AS max_targets_per_group,
           COUNT(*) AS determinant_groups
    FROM (
        SELECT COUNT(DISTINCT ss_visit_segment) AS target_count
        FROM joined
        GROUP BY {left_attr}, {right_attr}
    ) candidate_groups
    """,
    prefix=PREFIX,
    left_attr=stripped,
    right_attr=stripped,
    where=lambda left_attr, right_attr: left_attr != right_attr,
    distinct=True,
    top_k=0.03,
    order_by=[("violating_groups", "asc"), ("max_targets_per_group", "asc")],
)
