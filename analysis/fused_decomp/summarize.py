#!/usr/bin/env python3
"""Summarize the fused-query benchmark (original fused query vs its pieces on the 8-worker loop pool), sf1.

Runs are fetched from gs://.../abl_fused_sf1/<task>/runs to results_main/abl/fused_decomp/runs/ (--fetch).
Per query: pieces, original time, loop query phase, speed-up = original / loop (> 1: loop faster), and a value
check: the share of the loop's numeric output values (rounded to 6 significant digits) that also
appear among the original's output values (100% = every per-candidate number is in the fused output).
Writes results_main/abl/fused_decomp/summary.md.  Usage: summarize.py [--fetch]
"""
import csv
import json
import math
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
D = os.path.join(ROOT, "results_main", "abl", "fused_decomp")
B = "gs://ruiyingm-260511-parallel-exp/abl_fused_sf1"
TASKS = ("correlated_pairs", "fd_hard", "trend_diagnosis_a")


# why a query's values found is below 100% (checked by hand against results.csv.gz; none is a decomposition error)
VALUE_NOTES = {
    "fused_projection__duckdb_cp_run2_007": "true corr is 0: original and pieces both give float noise (~1e-15) that differs run to run",
    "fused_projection__duckdb_fd_hard_run13_006": "original ORDER BY 1 LIMIT 25 over all candidates; each piece keeps its own 25 segments",
    "fused_projection__pg_cp_run4_014": "agent's TABLESAMPLE SYSTEM (5): each run reads different blocks",
    "fused_projection__pg_cp_run5_014": "agent's TABLESAMPLE: each run reads different blocks",
    "grouping_sets__duckdb_td_a_run1_003": "agent's USING SAMPLE 5 PERCENT (system): each run reads different blocks",
    "lateral_values_unpivot__duckdb_td_a_run3_001": "original keeps the top 40 over all candidates (LIMIT 40); each piece keeps its own top 40",
    "lateral_values_unpivot__duckdb_td_a_run3_002": "original keeps the top 40 over all candidates (LIMIT 40); each piece keeps its own top 40",
    "lateral_values_unpivot__duckdb_td_a_run3_005": "original keeps the top 100 over all candidates (LIMIT 100); each piece keeps its own top 100",
    "lateral_values_unpivot__pg_td_a_run1_002": "7/9 candidates identical; the 2 length-decile ones split ties in ORDER BY length(...) differently (n 94,959 vs 94,957)",
    "lateral_values_unpivot__pg_td_a_run3_001": "original keeps the top 150 over all candidates (LIMIT 150); each piece keeps its own top 150",
    "lateral_values_unpivot_threshold__duckdb_td_a_run3_001": "agent's approx_quantile thresholds are approximate and vary run to run (12.12 vs 11.73)",
}


def fetch():
    os.makedirs(os.path.join(D, "runs"), exist_ok=True)
    for t in TASKS:
        subprocess.run(["gsutil", "-m", "-q", "rsync", "-r", f"{B}/{t}/runs", os.path.join(D, "runs")],
                       stderr=subprocess.DEVNULL)


def one(name, setup):
    d = os.path.join(D, "runs", name, setup)
    if not os.path.isdir(d):
        return None
    st = json.load(open(f"{d}/run_status.json")) if os.path.exists(f"{d}/run_status.json") else {"status": "running"}
    ev = list(csv.DictReader(open(f"{d}/events.csv"))) if os.path.exists(f"{d}/events.csv") else []
    q = [e for e in ev if e["kind"] == "query"]
    ok = [e for e in q if e["ok"] == "1"]
    span = (max(float(e["t_end"]) for e in q) - min(float(e["t_start"]) for e in q)) if q else None
    errs = sorted({e["error"][:120] for e in q if e["ok"] == "0"})
    return {"status": st["status"] if not errs or st["status"] != "ok" else "error", "secs": span,
            "done": len(ok), "errs": errs, "dir": d}


def numbers(path):
    import pandas as pd
    if not os.path.exists(path):
        return None
    df = pd.read_csv(path, low_memory=False)
    df = df[[c for c in df.columns if c not in ("__dl_qidx__", "_qidx")]]   # the loop's query-index column
    out = []
    for v in df.to_numpy().ravel():
        try:
            f = float(v)
        except (TypeError, ValueError):
            continue
        if math.isfinite(f):
            out.append(float(f"{f:.6g}"))
    return out


def fmt(x):
    return "–" if x is None else (f"{x:.2f}s" if x < 100 else f"{x:,.0f}s")


def main():
    if "--fetch" in sys.argv:
        fetch()
    calls = json.load(open(os.path.join(D, "calls.json")))
    c_sql = {c["name"]: json.load(open(os.path.join(D, "calls", c["name"], "queries.json")))["original"] for c in calls}
    L = ["# Fused query vs loop (its per-candidate pieces on an 8-worker pool), sf1", "",
         "29 fused queries written by vanilla agents (`results_main/vanilla_fused_queries/`, at most 9 per method), "
         "each run on the database it came from. **original** = the fused query as written, one connection; "
         "**loop** = one piece per candidate (shared joins/filters kept in every piece, no prefix materialization), "
         "8-worker pool as in duckloop / pgloop. 20 GB, 8 threads (PG max_parallel_workers=8), cold cache per run, "
         "1-h cap. Generated by `analysis/fused_decomp/summarize.py`.", "",
         "- **speed-up** = original / loop (> 1: loop faster). Times are query time only (no connect / cleanup).",
         "- **values found**: share of the loop's numeric results that also appear in the original's output "
         "(rounded to 6 significant digits) -- a check that the pieces compute the same numbers. Below 100% "
         "is expected when the agent's query samples the table itself (`USING SAMPLE` / `TABLESAMPLE`: each run "
         "draws different blocks; marked *own sampling*) or keeps a top-k per piece (`LIMIT`: pieces cover rows the "
         "original cut off).", "",
         "| db | task | method | query | pieces | original | loop | speed-up | values found | status (orig / loop) |",
         "|---|---|---|---|---|---|---|---|---|---|"]
    agg = {}
    notes = []
    for c in calls:
        o, lo = one(c["name"], "original"), one(c["name"], "loop")
        sp = o["secs"] / lo["secs"] if o and lo and o["status"] == "ok" and lo["status"] == "ok" and lo["secs"] else None
        vf = "–"
        if o and lo and o["status"] == "ok" and lo["status"] == "ok":
            on, ln = numbers(f"{o['dir']}/results.csv.gz"), numbers(f"{lo['dir']}/results.csv.gz")
            if on is not None and ln:
                S = set(on)
                vf = f"{100 * sum(v in S for v in ln) / len(ln):.0f}%"
                if re.search(r"\b(TABLE)?SAMPLE\b", c_sql[c["name"]], re.I):
                    vf += " (own sampling)"
        if sp is not None:
            agg.setdefault((c["engine"], c["method"]), []).append((o["secs"], lo["secs"]))
        for s, r in (("original", o), ("loop", lo)):
            if r and r["errs"]:
                notes.append(f"- {c['name']} {s}: {'; '.join(r['errs'])}")
        prog = "" if not lo or lo["status"] == "ok" else f" ({lo['done']}/{c['n_rendered']} pieces)"
        L.append(f"| {c['engine']} | {c['task']} | {c['method']} | {c['name'].split('__')[1]} | {c['n_rendered']} "
                 f"| {fmt(o and o['secs'])} | {fmt(lo and lo['secs'])} "
                 f"| {'–' if sp is None else f'**{sp:.2f}×**'} | {vf} "
                 f"| {(o or {}).get('status', 'pending')} / {(lo or {}).get('status', 'pending')}{prog} |")
    L += ["", "## Per (db, method): both finished", "",
          "| db | method | queries | Σ original | Σ loop | speed-up (Σ) | loop faster in |", "|---|---|---|---|---|---|---|"]
    for (e, m), xs in sorted(agg.items()):
        so, sl = sum(x[0] for x in xs), sum(x[1] for x in xs)
        L.append(f"| {e} | {m} | {len(xs)} | {fmt(so)} | {fmt(sl)} | **{so / sl:.2f}×** "
                 f"| {sum(x[0] > x[1] for x in xs)}/{len(xs)} |")
    L += ["", "## Values found below 100%", ""] + [f"- **{k.split('__')[1]}** ({k.split('__')[0]}): {v}"
                                                   for k, v in VALUE_NOTES.items()]
    if notes:
        L += ["", "## Errors", ""] + notes
    open(os.path.join(D, "summary.md"), "w").write("\n".join(L) + "\n")
    print("\n".join(L))


if __name__ == "__main__":
    main()
