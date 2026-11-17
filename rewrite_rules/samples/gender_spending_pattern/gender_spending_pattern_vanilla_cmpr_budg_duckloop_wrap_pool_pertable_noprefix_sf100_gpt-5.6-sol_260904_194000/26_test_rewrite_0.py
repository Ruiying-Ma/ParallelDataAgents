"""Rewrite of 26_test.py using `prefix` — hoist all_sales, loop per candidate."""

import pathlib, importlib.util, duckdb

_p = pathlib.Path(__file__).with_name("26_test.py")
_real = duckdb.connect
duckdb.connect = lambda *a, **k: type("_D", (), {"loop": lambda *a, **k: None})()
_spec = importlib.util.spec_from_file_location("t26", _p)
_m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m)
duckdb.connect = _real
candidates = _m.candidates
_union = _m._union
PREFIX = "WITH all_sales AS (" + _union + ")"
template = (
    "SELECT 100.0 * (fv - mv) / NULLIF((abs(fv) + abs(mv)) / 2.0, 0) AS pct_diff\n"
    "FROM (\n"
    "    SELECT {candidate} FILTER (WHERE gender='F') AS fv,\n"
    "           {candidate} FILTER (WHERE gender='M') AS mv\n"
    "    FROM all_sales WHERE gender IN ('F','M') AND net_paid IS NOT NULL\n"
    ") x"
)
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    template,
    prefix=PREFIX,
    candidate=candidates,
    top_k=0.10,
    order_by=[("pct_diff", "desc")],
)
