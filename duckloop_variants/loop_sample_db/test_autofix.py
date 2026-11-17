#!/usr/bin/env python3
"""Test corpus for _materialize.autofix_sql (keyword-as-bare-alias repair).

Loads wrap/_materialize.py directly (no package import) and checks:
  - the 4 real trial keywords (cost, columns, attribute, values), single + combined
  - true-negatives that must NOT be touched
  - prefix mode (bare WITH block)
  - case 2 (keyword fixed, deeper error remains -> ok False)
  - log-line rendering
Run: python3 duckloop_variants/loop_sample_db/test_autofix.py
"""
import importlib.util
from pathlib import Path

import duckdb

_HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("mat", _HERE / "wrap" / "_materialize.py")
mat = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mat)

con = duckdb.connect()
fails = []


def check(name, cond, detail=""):
    print(f"  {'ok ' if cond else 'FAIL'} {name}" + (f"  [{detail}]" if detail and not cond else ""))
    if not cond:
        fails.append(name)


print("== positives: keyword bare-aliases get AS, parse cleanly ==")
for kw in ["cost", "columns", "attribute", "values"]:
    sql = f"SELECT x {kw} FROM t"
    fixed, toks, ok = mat.autofix_sql(con, sql)
    check(f"single '{kw}'", ok and toks == [kw] and fixed == f"SELECT x AS {kw} FROM t",
          f"ok={ok} toks={toks} fixed={fixed!r}")

combo = "SELECT a cost, b columns, c attribute, d values FROM t"
fixed, toks, ok = mat.autofix_sql(con, combo)
check("combined 4 keywords", ok and set(toks) == {"cost", "columns", "attribute", "values"},
      f"ok={ok} toks={toks}")
check("combined dedup order preserved", toks == ["cost", "columns", "attribute", "values"], f"toks={toks}")

# a keyword appearing twice -> deduped in the token list
fixed, toks, ok = mat.autofix_sql(con, "SELECT a cost, b cost FROM t")
check("repeated keyword deduped", ok and toks == ["cost"], f"toks={toks} fixed={fixed!r}")

print("\n== true-negatives: must be returned UNCHANGED, no tokens ==")
negatives = {
    "valid AS alias":        "SELECT x AS cost FROM t",
    "already-quoted alias":  'SELECT x "cost" FROM t',
    "keyword as column ref": "SELECT cost FROM t",
    "string literal 'cost'": "SELECT 'cost' FROM t",
    "correct ORDER BY":      "SELECT x FROM t ORDER BY x",
    "real VALUES clause":    "SELECT * FROM (VALUES (1),(2)) v(x)",
    "plain valid query":     "SELECT a, b FROM t WHERE a > 1",
}
for name, sql in negatives.items():
    fixed, toks, ok = mat.autofix_sql(con, sql)
    check(name, toks == [] and fixed == sql, f"toks={toks} fixed={fixed!r}")

print("\n== prefix mode (bare WITH block, no terminal SELECT) ==")
prefix = ("WITH raw AS (\n  SELECT ss_wholesale_cost cost, count(*) columns\n"
          "  FROM store_sales\n)")
fixed, toks, ok = mat.autofix_sql(con, prefix, is_prefix=True)
check("prefix keyword aliases fixed", ok and set(toks) == {"cost", "columns"}, f"ok={ok} toks={toks}")
check("prefix AS inserted", "AS cost" in fixed and "AS columns" in fixed, f"fixed={fixed!r}")
# a clean prefix is untouched
cleanpfx = "WITH raw AS (\n  SELECT a AS x, b AS y FROM t\n)"
fixed, toks, ok = mat.autofix_sql(con, cleanpfx, is_prefix=True)
check("clean prefix untouched", ok and toks == [] and fixed == cleanpfx, f"toks={toks}")

print("\n== case 2: keyword fixed, deeper (non-keyword) syntax error remains ==")
# 'cost' is a keyword-alias (fixable); the trailing 'FROM FROM' is a real syntax error
sql = "SELECT x cost FROM FROM t"
fixed, toks, ok = mat.autofix_sql(con, sql)
check("case2 keyword collected", toks == ["cost"], f"toks={toks}")
check("case2 not ok (deeper error)", ok is False, f"ok={ok}")
check("case2 AS was applied to fixed", "AS cost" in fixed, f"fixed={fixed!r}")

print("\n== case 3: cap at max_iters ==")
many = "SELECT " + ", ".join(f"c{i} cost" for i in range(8)) + " FROM t"
fixed, toks, ok = mat.autofix_sql(con, many, max_iters=5)
check("case3 hits cap -> not ok", ok is False, f"ok={ok} toks={toks}")

print("\n== log-line rendering ==")
l1 = mat.autofix_log_line(["cost", "columns"], True, running="query")
check("log case1 query", l1.startswith("[autofix] Inserted AS before keyword aliases {cost, columns}")
      and "running the corrected query" in l1 and "Tip:" in l1, l1)
l2 = mat.autofix_log_line(["cost"], True, target=" in the prefix")
check("log case1 prefix (no running)", " in the prefix" in l2 and "running the corrected" not in l2, l2)
l3 = mat.autofix_log_line(["columns", "values"], True, target=" in the loop queries", running="sweep")
check("log case1 loop sweep", " in the loop queries" in l3 and "running the corrected sweep" in l3, l3)
l4 = mat.autofix_log_line(["cost", "columns"], False)
check("log case2/3 advisory", l4.startswith("[autofix] These alias names are DuckDB keywords")
      and "outside auto-fix scope" in l4 and "running the corrected" not in l4, l4)

print()
for s in [l1, l2, l3, l4]:
    print("  >>", s)

print("\n" + ("ALL PASS" if not fails else f"FAILURES: {fails}"))
raise SystemExit(1 if fails else 0)
