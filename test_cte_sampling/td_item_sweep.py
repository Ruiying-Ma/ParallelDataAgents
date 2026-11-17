#!/usr/bin/env python3
"""trend_diagnosis_hard sf10: item-universe samples (universe_sample.py, root=item)
at several item counts / seeds; on each sample (and the full DB) compute
  F = trend.sql, S = trend_subgroup.sql (ground-truth predicate), C = trend.sql with
  the predicate negated, and metric.sql's explanatory_power / concentration.
Prints per-year rows (n_product_stores = support) for F and S, and the metric.
Usage: python td_item_sweep.py <full.duckdb> <outdir> [--n 500,1000,...] [--seeds 0,1,2]
"""
import argparse, json, os, sys, time
from pathlib import Path
import duckdb

HERE = Path(__file__).resolve().parent
TD = HERE.parent / "tasks" / "trend_diagnosis_hard"
sys.path.insert(0, str(HERE))
import universe_sample as U  # noqa: E402

TREND = (TD / "trend.sql").read_text()
SUB = (TD / "trend_subgroup.sql").read_text()
PRED = ("     AND ib2.ib_lower_bound < ib1.ib_lower_bound\n"
        "     AND hd2.hd_dep_count > hd1.hd_dep_count\n")
assert PRED in SUB
COMP = SUB.replace(PRED, "     AND NOT (ib2.ib_lower_bound < ib1.ib_lower_bound\n"
                         "              AND hd2.hd_dep_count > hd1.hd_dep_count)\n")
METRIC = (TD / "metric.sql").read_text()


def evaluate(db):
    con = duckdb.connect(str(db), read_only=True)
    con.execute("SET threads=4; SET memory_limit='20GB'")
    out = {}
    for name, q in (("F", TREND), ("S", SUB), ("C", COMP)):
        df = con.execute(q).df()
        con.register(f"_{name}", df)
        con.execute(f"CREATE TEMP TABLE {name} AS SELECT * FROM _{name}")
        out[name] = df.to_dict("records")
    ep, conc = con.execute(METRIC).fetchone()
    out["ep"], out["conc"] = ep, conc
    out["ss_rows"] = con.execute("SELECT count(*) FROM store_sales").fetchone()[0]
    con.close()
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("full"); ap.add_argument("outdir")
    ap.add_argument("--n", default="500,1000,2000,5000,10000,20000")
    ap.add_argument("--seeds", default="0,1,2")
    a = ap.parse_args()
    od = Path(a.outdir); od.mkdir(parents=True, exist_ok=True)
    res = {"full": evaluate(a.full)}
    print(f"full: ep={res['full']['ep']:.3f} conc={res['full']['conc']:.3f}", flush=True)
    for n in [int(x) for x in a.n.split(",")]:
        for s in [int(x) for x in a.seeds.split(",")]:
            p = od / f"i{n}_s{s}.duckdb"
            if not p.exists():
                U.build(a.full, p, root="item", n=n, seed=s, log=lambda m: None)
            r = evaluate(p)
            r["MB"] = round(p.stat().st_size / 1e6, 1)
            res[f"{n}_{s}"] = r
            print(f"n={n} seed={s}: {r['MB']} MB ss={r['ss_rows']:,} ep={r['ep']:.3f} conc={r['conc']:.3f}", flush=True)
            if n >= 5000:  # keep disk use bounded
                p.unlink()
    (od / "sweep.json").write_text(json.dumps(res, default=str, indent=1))


if __name__ == "__main__":
    main()
