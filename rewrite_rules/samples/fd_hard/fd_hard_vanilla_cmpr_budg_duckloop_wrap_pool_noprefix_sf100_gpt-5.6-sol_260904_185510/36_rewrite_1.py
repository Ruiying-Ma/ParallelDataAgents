"""Fused single-query variant of 36_rewrite_0.py (prefix + one fused SELECT, no top_k).

Collapse: the inner GROUP BY includes {candidate}, so value_count == 1 always ->
violating_segments == 0, max_values_per_segment == 1 / NULL, and
candidate_cardinality == COUNT(DISTINCT {candidate}). So the sweep only needs
COUNT(DISTINCT {candidate}) per candidate.

Two levers:
  * `prefix` — the 10-table join is loop-invariant, so duckloop materializes it ONCE
    (as `joined`) instead of re-running it per candidate.
  * fusion — all candidates' COUNT(DISTINCT) go in ONE SELECT over `joined` (a single
    scan of the materialized table), then UNION ALL unpivots the 1-row result into one
    row per candidate. No top_k in the mqo tests, so there is no reason to keep
    per-candidate rows; fusing removes the 80 redundant scans of `joined`.

COUNT(DISTINCT) skips nulls, so the `IS NOT NULL` filter is unnecessary. Prefix
columns are quoted with their dotted names so a candidate string indexes straight in.
Exact under wrap_pool (no sub-sampling).
"""

import pathlib
import importlib.util
import duckdb

# reuse the candidate list from the original (stub the DB so its loop doesn't run on import)
_p = pathlib.Path(__file__).with_name("36.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("orig36", _p)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)
duckdb.connect = _real
candidates = _m.candidates

# prefix: the 10-table join, materialized ONCE; keep each column's dotted name
_cols = ",\n           ".join(f'{c} AS "{c}"' for c in candidates)
PREFIX = f"""
WITH joined AS (
    SELECT {_cols}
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

# fuse all candidates into ONE SELECT over `joined` (single scan), then unpivot
_aggs = ", ".join(f'count(DISTINCT "{c}") AS c{i}' for i, c in enumerate(candidates))
_rows = " UNION ALL ".join(
    f"SELECT '{c}' AS candidate, 0 AS violating_segments, "
    f"CASE WHEN c{i} > 0 THEN 1 END AS max_values_per_segment, "
    f"c{i} AS candidate_cardinality FROM a"
    for i, c in enumerate(candidates)
)
query = f"WITH a AS (SELECT {_aggs} FROM joined) {_rows}"

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)
con.loop("{q}", q=[query], prefix=PREFIX)
