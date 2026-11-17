#!/usr/bin/env python3
"""Turn the decompositions (results_main/abl/fused_decomp/queries/<name>/{original.sql,pieces.json}) into the
abl_parallel runner's input: <exp>/calls/<name>/queries.json (+ calls.json), so the worker driver runs, per query,
  original    the fused query as written (one connection)
  loop        the pieces on an 8-worker pool          (duckloop / pgloop pool path)
  vanilla     the pieces in UNION ALL batches of 8    (duckloop batched path)
  sequential  the pieces one at a time, one connection
No prefix (the pieces carry their own CTEs). The duckloop / pgloop helpers (wrap, PG session budget) come from a
reference trial. Usage: build_bench.py [--out results_main/abl/fused_decomp]
"""
import glob
import json
import os
import re
import shutil
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
Q = os.path.join(ROOT, "results_main", "abl", "fused_decomp", "queries")
REF_PKG = {"duckloop": glob.glob(os.path.join(ROOT, "results_main", "duck", "sf10", "correlated_pairs", "*duckloop*"))[0],
           "pgloop": glob.glob(os.path.join(ROOT, "results_main", "pg", "sf10", "correlated_pairs", "*duckloop*"))[0]}


def main(out):
    calls = []
    os.makedirs(os.path.join(out, "calls"), exist_ok=True)
    for name in sorted(os.listdir(Q)):
        d = os.path.join(Q, name)
        if not os.path.exists(os.path.join(d, "pieces.json")):
            print(f"skip {name}: no pieces.json")
            continue
        orig = open(os.path.join(d, "original.sql")).read()
        P = json.load(open(os.path.join(d, "pieces.json")))
        task = re.search(r"task: (\S+)", orig).group(1)
        engine = "DuckDB" if P["engine"] == "duckdb" else "PG"
        pkg = "duckloop" if engine == "DuckDB" else "pgloop"
        q = {"name": name, "engine": engine, "task": task, "pkg": pkg, "prefix": "", "original": orig,
             "parts": [p["sql"] for p in P["pieces"]], "labels": [p["label"] for p in P["pieces"]],
             "method": name.split("__")[0], "save_results": True, "ref_trial": os.path.relpath(REF_PKG[pkg], ROOT)}
        os.makedirs(os.path.join(out, "calls", name), exist_ok=True)
        json.dump(q, open(os.path.join(out, "calls", name, "queries.json"), "w"), indent=1)
        calls.append({"name": name, "engine": engine, "task": task, "pkg": pkg, "trial": q["ref_trial"],
                      "n_rendered": len(q["parts"]), "method": q["method"]})
    json.dump(calls, open(os.path.join(out, "calls.json"), "w"), indent=1)
    print(f"{len(calls)} queries; pieces per query: {[c['n_rendered'] for c in calls]}")


if __name__ == "__main__":
    out = sys.argv[sys.argv.index("--out") + 1] if "--out" in sys.argv else os.path.join(ROOT, "results_main", "abl", "fused_decomp")
    main(out)
