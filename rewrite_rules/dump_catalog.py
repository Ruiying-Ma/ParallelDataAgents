"""dump_catalog.py -- standalone, read-only catalog extractor to run ON A WORKER over its cached
small sample DB. Emits the 4 catalog pieces untangle_template needs as JSON on stdout.

Only depends on `duckdb`. Opens the DB READ-ONLY (never writes / never touches the cache).

  python dump_catalog.py /path/to/db.sample....duckdb > catalog.json
"""
import json
import sys

import duckdb

path = sys.argv[1]
con = duckdb.connect(path, read_only=True)

_CAT_PRI = {"aggregate": 3, "window": 3, "macro": 2, "table_macro": 2}

# func categories (non-scalar): name -> {aggregate|window|macro|table_macro}, highest overload wins
func_cat = {}
for name, ftype in con.execute(
        "SELECT lower(function_name), function_type FROM duckdb_functions()").fetchall():
    if _CAT_PRI.get(ftype, 0) > _CAT_PRI.get(func_cat.get(name, ""), 0):
        func_cat[name] = ftype
func_cat = {k: v for k, v in func_cat.items() if v in _CAT_PRI}

# reserved keywords
try:
    reserved = sorted(r[0].lower() for r in con.execute(
        "SELECT keyword_name FROM duckdb_keywords() WHERE keyword_category='reserved'").fetchall())
except Exception:
    reserved = []

# expandable relations: views + table macros + table functions
expandable = set()
try:
    expandable |= {r[0].lower() for r in con.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_type='VIEW'").fetchall()}
except Exception:
    pass
try:
    expandable |= {r[0].lower() for r in con.execute(
        "SELECT DISTINCT lower(function_name) FROM duckdb_functions() "
        "WHERE function_type IN ('table','table_macro')").fetchall()}
except Exception:
    pass

# table -> columns
table_columns = {}
try:
    for tbl, col in con.execute(
            "SELECT lower(table_name), lower(column_name) FROM information_schema.columns").fetchall():
        table_columns.setdefault(tbl, []).append(col)
except Exception:
    pass

json.dump({
    "func_cat": func_cat,
    "reserved": reserved,
    "expandable": sorted(expandable),
    "table_columns": {k: sorted(v) for k, v in table_columns.items()},
}, sys.stdout, indent=0)
