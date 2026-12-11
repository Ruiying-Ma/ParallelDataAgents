"""One agent-side scenario, run in a prepared layout's work/ dir (see run.py).

usage: python scenario.py <scenario> <mode>   (mode: base | v1 | v2 | v3)
"""
import sys

import duckdb

scenario, mode = sys.argv[1], sys.argv[2]
trim = {} if mode in ("v1", "v3") else {"top_k": 0.1}   # v1/v3 READMEs have no top_k
PREFIX = ("WITH j AS (SELECT s.*, d.kind FROM sensor s "
          "JOIN device d ON s.dev = d.dev)")
TEMPLATE = "SELECT corr(t, {col}) AS r, count(*) AS n FROM j WHERE kind = '{kind}'"
COLS = ["a", "b", "c", "d", "e"]
KINDS = ["pump", "fan", "valve", "motor"]

if scenario == "loop_nokill":
    import duckloop
    duckloop._sample._SMALL_PASS_LIMIT = 1e-4   # ~0 s: the default flow kills

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=4)

if scenario == "exec":
    res = con.execute("SELECT region, count(*) AS n, avg(t) AS avg_t "
                      "FROM sensor GROUP BY region ORDER BY region").df()
    print(f"[test] con.execute returned {len(res)} rows; "
          f"sum(n) = {int(res['n'].sum()) if len(res) else 0}")
elif scenario in ("loop", "loop_decline", "loop_nokill"):
    res = con.loop(TEMPLATE, prefix=PREFIX, col=COLS, kind=KINDS,
                   order_by=[("r", "desc")], **trim)
    print(f"[test] con.loop returned {len(res)} rows; top row: "
          f"{res.iloc[0].to_dict() if len(res) else None}")
elif scenario == "loop_single":
    res = con.loop(TEMPLATE, prefix=PREFIX, col=["c"], kind=["pump"])
    print(f"[test] con.loop returned {len(res)} rows: {res.to_dict('records')}")
else:
    raise SystemExit(f"unknown scenario {scenario!r}")
