#!/usr/bin/env python3
"""Rebuild a trend_diagnosis sf100 sample at a given ratio from the cached full DB
and dump the full F/S/C per-year-pair decomposition + the metric's spike-pair
detection, to debug why a ratio fails. Reads trend.sql from ~/td_score."""
import os, sys, importlib.util, duckdb
from pathlib import Path
HOME = Path.home()
sys.path.insert(0, "/home/ruiying021120/ParallelAgents/tasks")
spec = importlib.util.spec_from_file_location("sdb", "/home/ruiying021120/ParallelAgents/tasks/trend_diagnosis/_sample_db.py")
sdb = importlib.util.module_from_spec(spec); spec.loader.exec_module(sdb)

ratio = float(sys.argv[1]) if len(sys.argv) > 1 else 0.001
fulldb = str(HOME / "db_cache/trend_diagnosis/sf100/db.duckdb")
print(f"building sample ratio={ratio} from cached full db ...", flush=True)
out = sdb.build(fulldb, sample_ratio=ratio, min_rows=1000, max_rows=50000, seed=0)

trend = (HOME / "td_score/trend.sql").read_text().rstrip().rstrip(";")
A = "AND cd1.cd_marital_status <> cd2.cd_marital_status"
GT = "ib2.ib_lower_bound < ib1.ib_lower_bound AND hd2.hd_dep_count > hd1.hd_dep_count"
def wp(neg): return trend.replace(A, A + ("\n AND NOT (" if neg else "\n AND (") + GT + ")")

c = duckdb.connect(out)
def tt(q):
    df = c.execute(q).df(); df["d"] = df.avg_wholesale_price_year2 - df.avg_wholesale_price_year1
    return df
F, S, C = tt(trend), tt(wp(False)), tt(wp(True))
print(f"\n=== F (full) ratio={ratio} ===")
print(F[["year1","year2","d","n_product_stores"]].to_string(index=False))
print("=== S (GT subgroup) ===")
print(S[["year1","year2","d","n_product_stores"]].to_string(index=False))
print("=== C (complement) ===")
print(C[["year1","year2","d","n_product_stores"]].to_string(index=False))

mx = F.n_product_stores.max()
sup = F[F.n_product_stores >= 0.10 * mx]
spike = sup.loc[sup.d.abs().idxmax()]
sy = int(spike.year1)
dF = float(spike.d)
dS = float(S[S.year1 == sy].d.values[0]) if len(S[S.year1 == sy]) else None
dC = float(C[C.year1 == sy].d.values[0]) if len(C[C.year1 == sy]) else None
base = float(sup[sup.year1 != sy].d.mean())
print(f"\nmax n_f={mx}, support cutoff (10%)={0.10*mx:.0f}")
print(f"supported pairs (year1, n): {list(zip(sup.year1.tolist(), sup.n_product_stores.tolist()))}")
print(f"SPIKE pair detected = {sy}->{sy+1}  (largest |Δ_F| among supported)")
print(f"  Δ_F={dF:.3f}  Δ_S={dS}  Δ_C={dC}  base={base:.3f}")
if dS is not None and dC is not None and (dF - base) != 0:
    print(f"  EP   = (Δ_F-Δ_C)/(Δ_F-base) = {(dF-dC)/(dF-base):.3f}")
    print(f"  conc = (Δ_S-base)/(Δ_F-base) = {(dS-base)/(dF-base):.3f}")
c.close()
for p in (out, out + ".sizes.json"):
    try: os.remove(p)
    except OSError: pass
