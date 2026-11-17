"""Full-fusion rewrite of 40.py: all pairs in ONE query (+ filter in prefix).

Levers over 40_rewrite_0:
  1. push `WHERE gender IN ('F','M') AND net_paid IS NOT NULL` into the prefix.
  2. fuse ALL C(54,2)=1431 pairs into a single query via FILTER aggregates (see
     _pairfuse.build_fused): globals + per-attribute marginals + per-pair JOINT (A=1,B=1)
     sums/counts in one scan of the materialized all_sales; the other 3 cells of each
     2x2 pair are derived by inclusion-exclusion, and the per-pair avg_diff / group_count
     are arithmetic in the SELECT. One scan instead of 1431.

This is the maximal-fusion variant: ~6k FILTER aggregates in one (~3 MB) query, so it can
be slow to plan. See 40_rewrite_2.py for the chunked version. No top_k (mqo tests).
Exact vs 40.py (all attrs are CASE...ELSE 0 -> strictly binary, no NULL bin).
"""

import sys
import pathlib
import itertools
import importlib.util
import duckdb

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import _pairfuse as pf

_p = pathlib.Path(__file__).with_name("40.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("orig40", _p)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)
duckdb.connect = _real
attributes = _m.attributes

_union = _m.query.split("), binned AS (", 1)[0].split("all_sales AS (", 1)[1]
PREFIX = pf.prefix(_union)
pairs = list(itertools.combinations(range(len(attributes)), 2))
query = pf.build_fused(attributes, pairs)

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop("{q}", q=[query], prefix=PREFIX)
