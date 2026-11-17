#!/usr/bin/env python3
"""Score GT + wrong candidates on the cached sf100 small & large samples.
Reads trend.sql / metric.sql from its own directory. Arg: the sf100 cache dir."""
import sys, glob, duckdb
from pathlib import Path

HERE = Path(__file__).resolve().parent
trend = (HERE / "trend.sql").read_text().rstrip().rstrip(";")
metric = (HERE / "metric.sql").read_text()
A = "AND cd1.cd_marital_status <> cd2.cd_marital_status"
PREDS = {
    "GT (income∧deps)":  "ib2.ib_lower_bound < ib1.ib_lower_bound AND hd2.hd_dep_count > hd1.hd_dep_count",
    "income-only":       "ib2.ib_lower_bound < ib1.ib_lower_bound",
    "deps-only":         "hd2.hd_dep_count > hd1.hd_dep_count",
    "gender=F":          "cd1.cd_gender = 'F'",
    "cur-marital=M":     "cd2.cd_marital_status = 'M'",
    "i_current_price>50":"i_current_price > 50",
}
def wp(p, neg): return trend.replace(A, A + ("\n AND NOT (" if neg else "\n AND (") + p + ")")

def score(dbfile, label):
    # Read-write connect (some DuckDB builds reject read_only here); the scorer
    # only runs SELECT + CREATE TEMP TABLE, so the cached file is not modified.
    c = duckdb.connect(dbfile)
    c.execute("CREATE OR REPLACE TEMP TABLE F AS " + trend)
    sup = c.execute("SELECT n_product_stores FROM F WHERE year1=2001").fetchone()
    sup = sup[0] if sup else 0
    print(f"\n===== {label}   F-support(2001->02) = {sup:,} =====")
    print(f"  {'candidate':20s} {'EP':>8s} {'concentration':>14s}")
    rows = {}
    for n, p in PREDS.items():
        c.execute("CREATE OR REPLACE TEMP TABLE S AS " + wp(p, False))
        c.execute("CREATE OR REPLACE TEMP TABLE C AS " + wp(p, True))
        r = c.execute(metric).df()
        ep, co = float(r["explanatory_power"][0]), float(r["concentration"][0])
        rows[n] = (ep, co)
        print(f"  {n:20s} {ep:8.3f} {co:14.3f}{'   <-- GT' if n.startswith('GT') else ''}")
    c.close()
    wrong = {k: v for k, v in rows.items() if not k.startswith("GT")}
    bE = max(wrong, key=lambda k: wrong[k][0]); bC = max(wrong, key=lambda k: wrong[k][1])
    print(f"  best non-GT:  EP -> {bE} ({wrong[bE][0]:.3f})   concentration -> {bC} ({wrong[bC][1]:.3f})")

cache = sys.argv[1]
small = [f for f in glob.glob(f"{cache}/db.sample.duckdb__*") if not f.endswith(".sizes.json")]
large = [f for f in glob.glob(f"{cache}/db.sample.large.duckdb__*") if not f.endswith(".sizes.json")]
print(f"small sample file: {small}")
print(f"large sample file: {large}")
if small: score(small[0], "SMALL sample (ratio 0.001)")
if large: score(large[0], "LARGE sample (ratio 0.01)")
