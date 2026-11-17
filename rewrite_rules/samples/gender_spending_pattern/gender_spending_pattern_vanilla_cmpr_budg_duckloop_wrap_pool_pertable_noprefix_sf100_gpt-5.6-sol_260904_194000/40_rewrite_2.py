"""Chunked-fusion rewrite of 40.py: pairs fused in batches (+ filter in prefix).

Same fusion as 40_rewrite_1 (see _pairfuse.build_fused) but the 1431 pairs are split into
batches of CHUNK, so each query fuses ~CHUNK pairs (bounded size) and the loop runs
~ceil(1431/CHUNK) queries -> that many scans of the materialized all_sales, instead of
1431 (original) or 1 giant query (rewrite_1). A middle ground: far fewer scans than the
per-pair rewrite_0, without rewrite_1's multi-MB query. No top_k (mqo tests). Exact vs 40.py.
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
CHUNK = 100
queries = [
    pf.build_fused(attributes, pairs[k : k + CHUNK])
    for k in range(0, len(pairs), CHUNK)
]

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop("{q}", q=queries, prefix=PREFIX)
