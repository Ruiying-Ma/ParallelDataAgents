#!/usr/bin/env python3
"""Score GT + the run3 (#41) non-GT candidates on the 0.05 large-tier sample (sf100),
using the real trend.sql + metric.sql (predicate injected into cross_sales' WHERE)."""
import duckdb, sys
from pathlib import Path
sys.path.insert(0, "/home/ruiying021120/ParallelAgents/tasks")
import _db_cache

TD = "/home/ruiying021120/ParallelAgents/tasks/trend_diagnosis"
path = str(_db_cache.sample_cache_path("trend_diagnosis", "100",
        "db.sample.large.duckdb", 0.05, 10000, 500000))
trend = Path(TD + "/trend.sql").read_text().rstrip().rstrip(";")
metric = Path(TD + "/metric.sql").read_text()
A = "AND cd1.cd_marital_status <> cd2.cd_marital_status"
def wp(p, neg): return trend.replace(A, A + ("\n AND NOT (" if neg else "\n AND (") + p + ")")

PREDS = {
  "GT (income<∧deps>)":       "ib2.ib_lower_bound < ib1.ib_lower_bound AND hd2.hd_dep_count > hd1.hd_dep_count",
  "income-only (ib2<ib1)":    "ib2.ib_lower_bound < ib1.ib_lower_bound",
  "deps-only (hd2>hd1)":      "hd2.hd_dep_count > hd1.hd_dep_count",
  "sale_purchase 5001-7500":  "cd1.cd_purchase_estimate BETWEEN 5001 AND 7500",
  "promo_dmail='Y'":          "p_channel_dmail = 'Y'",
  "sale_marital='D'":         "cd1.cd_marital_status = 'D'",
  "current_vehicle=3":        "hd2.hd_vehicle_count = 3",
  "current_location='condo'": "ad2.ca_location_type = 'condo'",
  "current_marital='S'":      "cd2.cd_marital_status = 'S'",
  "sale_dep_count=1":         "hd1.hd_dep_count = 1",
  "current_dep_count=2":      "hd2.hd_dep_count = 2",
  "run3 overfit predicate":   ("hd2.hd_dep_count - hd1.hd_dep_count >= 1 "
                               "AND ad2.ca_location_type <> ad1.ca_location_type "
                               "AND (p_channel_dmail = 'Y' OR ad1.ca_location_type = 'single family' "
                               "OR cd2.cd_purchase_estimate > 7500)"),
}

c = duckdb.connect(path)
c.execute("SET memory_limit='12GB'"); c.execute("SET threads=6")
c.execute("SET temp_directory='/home/ruiying021120/ddb_bp'")
c.execute("CREATE OR REPLACE TEMP TABLE F AS " + trend)
sup = c.execute("SELECT max(n_product_stores) FROM F").fetchone()[0]
print(f"0.05 sample: support (max n_product_stores over year-pairs) = {sup:,}", flush=True)
print(f"  {'candidate':28s}{'EP':>9s}{'conc':>9s}   {'PASS?':>6s}", flush=True)
for n, p in PREDS.items():
    c.execute("CREATE OR REPLACE TEMP TABLE S AS " + wp(p, False))
    c.execute("CREATE OR REPLACE TEMP TABLE C AS " + wp(p, True))
    r = c.execute(metric).df()
    ep, co = float(r["explanatory_power"][0]), float(r["concentration"][0])
    ok = "PASS" if (ep >= 0.8 and co >= 3.5) else ""
    print(f"  {n:28s}{ep:9.3f}{co:9.3f}   {ok:>6s}{'  <-- GT' if n.startswith('GT') else ''}", flush=True)
c.close(); print("[done]", flush=True)
