#!/usr/bin/env python3
"""Dump the F/S/C decomposition + spike detection from an EXISTING cached sample
file (no rebuild). Arg: path to the sample .duckdb. Reads trend.sql from ~/td_score."""
import sys, duckdb
from pathlib import Path
HOME = Path.home()
dbfile = sys.argv[1]
trend = (HOME / "td_score/trend.sql").read_text().rstrip().rstrip(";")
A = "AND cd1.cd_marital_status <> cd2.cd_marital_status"
GT = "ib2.ib_lower_bound < ib1.ib_lower_bound AND hd2.hd_dep_count > hd1.hd_dep_count"
def wp(neg): return trend.replace(A, A + ("\n AND NOT (" if neg else "\n AND (") + GT + ")")
c = duckdb.connect(dbfile)  # read-write (read_only errors on these build files); SELECT-only
def tt(q):
    df = c.execute(q).df(); df["d"] = df.avg_wholesale_price_year2 - df.avg_wholesale_price_year1
    return df
F, S, C = tt(trend), tt(wp(False)), tt(wp(True))
print(f"\n=== F (full trend) — {dbfile.split('/')[-1]} ===")
print(F[["year1","year2","d","n_product_stores"]].to_string(index=False))
print("=== S (GT subgroup) ===")
print(S[["year1","year2","d","n_product_stores"]].to_string(index=False))
print("=== C (complement) ===")
print(C[["year1","year2","d","n_product_stores"]].to_string(index=False))
mx = F.n_product_stores.max(); sup = F[F.n_product_stores >= 0.10 * mx]
spike = sup.loc[sup.d.abs().idxmax()]; sy = int(spike.year1); dF = float(spike.d)
dS = float(S[S.year1 == sy].d.values[0]); dC = float(C[C.year1 == sy].d.values[0])
base = float(sup[sup.year1 != sy].d.mean())
print(f"\nmax n_f={mx}, support cutoff(10%)={0.10*mx:.0f}")
print(f"supported pairs (year1,n): {list(zip(sup.year1.tolist(), sup.n_product_stores.tolist()))}")
print(f"SPIKE pair detected = {sy}->{sy+1}  Δ_F={dF:.3f}  Δ_S={dS:.3f}  Δ_C={dC:.3f}  base={base:.3f}")
print(f"EP={(dF-dC)/(dF-base):.3f}  conc={(dS-base)/(dF-base):.3f}")
c.close()
