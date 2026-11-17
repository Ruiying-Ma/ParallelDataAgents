#!/usr/bin/env python3
"""Summarize the parallel-vs-batch runs (downloaded to results_main/abl/parallel_vs_batch/runs/).

Per call: materialization time, query-phase time, total, queries completed, status, for loop and vanilla;
speed-up = vanilla / loop (query phase, and total incl. materialization). A capped / failed run reports what
finished before it stopped (from events.csv). Writes results_main/abl/parallel_vs_batch/summary.md.
Usage: summarize.py [--fetch]   (--fetch: gsutil rsync the bucket first)
"""
import csv
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from count_loop_queries import RM  # noqa: E402

D = os.path.join(RM, "abl", os.environ.get("ABL_EXP", "parallel_vs_batch"))
B = os.environ.get("ABL_BUCKET", "gs://ruiyingm-260511-parallel-exp/abl_parallel")
TASKS = {"cp": "correlated_pairs", "fd_hard": "fd_hard", "gsp": "gender_spending_pattern",
         "hr_v2": "habitual_returner_discovery_v2", "td_a": "trend_diagnosis_a"}


def fetch():
    os.makedirs(os.path.join(D, "runs"), exist_ok=True)
    for t in TASKS.values():
        subprocess.run(["gsutil", "-m", "-q", "rsync", "-r", f"{B}/{t}/runs", os.path.join(D, "runs")],
                       stderr=subprocess.DEVNULL)


def one(call, setup):
    d = os.path.join(D, "runs", call, setup)
    if not os.path.isdir(d):
        return None
    st = json.load(open(os.path.join(d, "run_status.json"))) if os.path.exists(os.path.join(d, "run_status.json")) \
        else {"status": "running"}
    sm = json.load(open(os.path.join(d, "summary.json"))) if os.path.exists(os.path.join(d, "summary.json")) else {}
    ev = list(csv.DictReader(open(os.path.join(d, "events.csv")))) if os.path.exists(os.path.join(d, "events.csv")) else []
    q = [e for e in ev if e["kind"] in ("query", "batch")]
    done = sum(int(e["n"]) for e in q if e["ok"] == "1")
    err = sum(int(e["n"]) for e in q if e["ok"] == "0")
    mat = sum(float(e["secs"]) for e in ev if e["kind"] == "materialize")
    q_start = min((float(e["t_start"]) for e in q), default=None)
    q_end = max((float(e["t_end"]) for e in q), default=None)
    qs = sm.get("queries_s") if sm.get("status") == "ok" else ((q_end - q_start) if q else None)
    peak = None
    if os.path.exists(os.path.join(d, "sys.csv")):
        rows = list(csv.DictReader(open(os.path.join(d, "sys.csv"))))
        if rows:
            peak = {"mem_used_mb": max(int(r["mem_used_mb"]) for r in rows),
                    "cpu_pct_mean": sum(float(r["cpu_pct"]) for r in rows) / len(rows),
                    "iowait_pct_mean": sum(float(r["cpu_iowait_pct"]) for r in rows) / len(rows)}
    return {"status": st["status"], "reason": st.get("reason", ""), "wall_s": st.get("wall_s"),
            "total_s": sm.get("total_s"), "mat_s": mat, "queries_s": qs, "done": done, "err": err,
            "n": sm.get("n_queries"), "peak": peak}


def fmt(x, unit="s"):
    return "–" if x is None else (f"{x:,.1f}{unit}" if x < 100 else f"{x:,.0f}{unit}")


def three_way(calls):
    """loop vs union-all (vanilla) vs sequential, when sequential runs exist."""
    if not any(one(c["name"], "sequential") for c in calls):
        return []
    L = ["", "## Three-way: loop vs UNION ALL batches (vanilla) vs sequential", "",
         "Query phase per setup; speed-up = sequential / setup (> 1: faster than running the queries one at a time "
         "on one connection). Capped runs: queries finished in the cap.", "",
         "| db | task | call | N | sequential | loop | union-all | loop vs seq | union-all vs seq | loop vs union-all |",
         "|---|---|---|---|---|---|---|---|---|---|"]
    agg = {}
    for c in calls:
        r = {s: one(c["name"], s) for s in ("loop", "vanilla", "sequential")}
        if not r["sequential"]:
            continue

        def cell(x):
            if not x:
                return "–"
            return fmt(x["queries_s"]) if x["status"] == "ok" else f"{x['status']} {x['done']}/{c['n_rendered']}"

        def sp(a, b):   # time(a) / time(b): how much faster b is than a
            ra, rb = r[a], r[b]
            if ra and rb and ra["status"] == "ok" and rb["status"] == "ok" and rb["queries_s"]:
                return ra["queries_s"] / rb["queries_s"]
            if ra and rb and ra["status"] != "ok" and rb["status"] != "ok" and ra["done"]:
                return rb["done"] / ra["done"]   # both capped: throughput ratio
            return None
        f = lambda x: "–" if x is None else f"{x:.2f}×"  # noqa: E731
        sl, sv, lv = sp("sequential", "loop"), sp("sequential", "vanilla"), sp("vanilla", "loop")
        L.append(f"| {c['engine']} | {c['task']} | {c['name'].split('_run')[-1].join(['run', ''])} | {c['n_rendered']:,} "
                 f"| {cell(r['sequential'])} | {cell(r['loop'])} | {cell(r['vanilla'])} | **{f(sl)}** | {f(sv)} | {f(lv)} |")
        if all(r[s] and r[s]["status"] == "ok" for s in r):
            agg.setdefault((c["engine"], c["task"]), []).append(r)
    L += ["", "Per (db, task), calls where all three finished (sums of query phases):", "",
          "| db | task | calls | Σ sequential | Σ loop | Σ union-all | loop vs seq | union-all vs seq |",
          "|---|---|---|---|---|---|---|---|"]
    for (e, t), rs in sorted(agg.items()):
        sq, lo, va = (sum(r[s]["queries_s"] for r in rs) for s in ("sequential", "loop", "vanilla"))
        L.append(f"| {e} | {t} | {len(rs)} | {fmt(sq)} | {fmt(lo)} | {fmt(va)} | **{sq / lo:.2f}×** | {sq / va:.2f}× |")
    return L


def main():
    if "--fetch" in sys.argv:
        fetch()
    calls = json.load(open(os.path.join(D, "calls.json")))
    L = [f"# Parallel (loop) vs batched (vanilla){' vs sequential' if any(one(c['name'], 'sequential') for c in calls) else ''} on sf{os.environ.get('ABL_SF', '10')}", "",
         "One row per sampled con.loop call; generated by `analysis/abl_parallel/summarize.py`. loop = 8-worker pool, "
         "one query at a time per worker; vanilla = UNION ALL batches of 8, one batch at a time. Both: prefix "
         "materialized first (same code), 20 GB, 8 threads, cold cache, "
         f"{os.environ.get('ABL_CAP_MIN', '30')}-min cap per run.", "",
         "- **query phase**: first query start -> last query end (excludes materialization). **total**: whole run "
         "(connect + materialize + queries + cleanup).",
         "- **speed-up** = vanilla / loop (> 1: loop faster). Only when both runs finished (`ok`); a capped run shows "
         "how many queries finished in the cap.", "",
         "| db | task | call | N | prefix mat. | loop: query phase | vanilla: query phase | speed-up (query) "
         "| loop total | vanilla total | speed-up (total) | loop done | vanilla done | status (loop / vanilla) |",
         "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    agg = {}
    for c in calls:
        lo, va = one(c["name"], "loop"), one(c["name"], "vanilla")
        if lo is None and va is None:
            continue

        def g(r, k):
            return r.get(k) if r else None
        both = lo and va and lo["status"] == "ok" and va["status"] == "ok"
        sq = va["queries_s"] / lo["queries_s"] if both and lo["queries_s"] else None
        stt = va["total_s"] / lo["total_s"] if both and lo["total_s"] else None
        if both:
            agg.setdefault((c["engine"], c["task"]), []).append((sq, stt, lo, va))
        L.append(f"| {c['engine']} | {c['task']} | {c['name'].split('_run')[-1].join(['run', ''])} | {c['n_rendered']:,} "
                 f"| {fmt(g(lo, 'mat_s') or g(va, 'mat_s'))} | {fmt(g(lo, 'queries_s'))} | {fmt(g(va, 'queries_s'))} "
                 f"| {'–' if sq is None else f'**{sq:.2f}×**'} | {fmt(g(lo, 'total_s') or g(lo, 'wall_s'))} "
                 f"| {fmt(g(va, 'total_s') or g(va, 'wall_s'))} | {'–' if stt is None else f'{stt:.2f}×'} "
                 f"| {g(lo, 'done')}/{c['n_rendered']} | {g(va, 'done')}/{c['n_rendered']} "
                 f"| {g(lo, 'status') or 'pending'} / {g(va, 'status') or 'pending'} |")
    L += ["", "## Per (db, task): both-finished calls", "",
          "| db | task | calls | Σ loop query phase | Σ vanilla query phase | speed-up (Σ query) | speed-up (Σ total) "
          "| per-call speed-ups |", "|---|---|---|---|---|---|---|---|"]
    for (e, t), xs in sorted(agg.items()):
        lq = sum(x[2]["queries_s"] for x in xs); vq = sum(x[3]["queries_s"] for x in xs)
        lt = sum(x[2]["total_s"] for x in xs); vt = sum(x[3]["total_s"] for x in xs)
        L.append(f"| {e} | {t} | {len(xs)} | {fmt(lq)} | {fmt(vq)} | **{vq / lq:.2f}×** | {vt / lt:.2f}× "
                 f"| {', '.join(f'{x[0]:.2f}×' for x in xs)} |")
    L += three_way(calls)
    open(os.path.join(D, "summary.md"), "w").write("\n".join(L) + "\n")
    print("\n".join(L))


if __name__ == "__main__":
    main()
