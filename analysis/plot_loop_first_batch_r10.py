#!/usr/bin/env python3
"""Same plot as plot_loop_first_batch.py (stage (i): loop first batch -> rest of the sample pass, one dot per
[Y/N] prompt; x = printed ETA, y = killed in the last progress row above the prompt), over the loop ("ours")
trials of the sheet tab "R prompt (10 runs)": 66 (task, sf, db) settings x 10 runs = the 234 R-tab runs
(parallel_results/sheet_by_prompt/R_prompt/<cell>/<db>/ours/) + the 426 r21 top-up runs
(parallel_results/<task>/trials/, gpt-5.6-sol_2611*, ts >= 261110_0430). Prompts whose first batch shows a
query bug (probe_decisions.buggy_batch: gsp NULL bin) are excluded.
Writes results_main_aug_aug/r10_loop_first_batch_scatter.png (+ .tsv).
Also stage (ii): loop sample -> larger, x = estimated time of the larger-sample run, y = stddev / |top-1 metric
value| (as results_main/probe_decisions_loop_tier_scatter.png) -> r10_loop_sample_larger_scatter.png (+ .tsv)."""
import math
import glob
import os
import random
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import extract_probe_answers as X  # noqa: E402
import probe_decisions as P  # noqa: E402

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "results_main_aug_aug")
FAMILY = {"correlated_pairs": "cp", "fd_hard": "fd", "gender_spending_pattern": "gsp",
          "habitual_returner_discovery": "hr", "trend_diagnosis": "td"}
METRIC = {"cp": "abs_pearson", "fd": "violating_groups", "gsp": "avg_diff", "hr": "purity",
          "td": "explanatory_power"}
GROUPS = {"gender_spending_pattern": 4, "gender_spending_pattern_b": 8, "gender_spending_pattern_c": 2}


# the task prompt's thresholds x_t (all "higher is better"); fd: Delta = 0 if violating_groups = 0 else 1
BARS = {"correlated_pairs": [("abs_pearson", 0.9)], "correlated_pairs_v2": [("abs_pearson", 0.9)],
        "gender_spending_pattern": [("avg_diff", 47.0)], "gender_spending_pattern_b": [("avg_diff", 21.0)],
        "gender_spending_pattern_c": [("avg_diff", 70.0)],
        "habitual_returner_discovery_v2": [("purity", 1.0), ("coverage", 1.0)],
        "habitual_returner_discovery_v2_v1": [("purity", 1.0), ("coverage", 0.99)],
        "trend_diagnosis_a": [("explanatory_power", 0.75), ("concentration", 2.2)],
        "trend_diagnosis_a_c": [("explanatory_power", 0.75), ("concentration", 2.2)]}


def delta(task, fam, x):
    """Delta = (x_t - (x + 2 sigma)) / x_t for the top-1 query (sigma = the range's max when a range is printed),
    the largest over the task's metrics that the query outputs (with a printed sigma); fd: 0 if the top-1
    violating_groups = 0, else 1. (None, None) when the query outputs none of the task's metrics."""
    if fam == "fd":
        v, _ = P.metric_of("cp", x, "violating_groups")
        return (None, None) if v is None else (0.0 if v == 0 else 1.0, "violating_groups")
    worst, which = None, None
    for col, bar in BARS[task]:
        v, sd = P.metric_of("cp", x, col)
        if v is None or sd is None:
            continue
        g = (bar - (v + 2 * sd)) / bar
        if worst is None or g > worst:
            worst, which = g, col
    return worst, which


def task_of(name):
    return name.split("_vanilla_cmpr")[0]


def trials():
    out = glob.glob(os.path.join(ROOT, "parallel_results/sheet_by_prompt/R_prompt/*/*/ours/*/raw_trace.jsonl"))
    for raw in glob.glob(os.path.join(ROOT, "parallel_results/*/trials/*duckloop*gpt-5.6-sol_2611*/raw_trace.jsonl")):
        n = os.path.basename(os.path.dirname(raw))
        if n[-13:] >= "261110_0430":
            out.append(raw)
    return sorted(os.path.dirname(r) for r in out)


rows, rows2 = [], []
T = trials()
for trial in T:
    name = os.path.basename(trial)
    task = task_of(name)
    fam = next(v for k, v in FAMILY.items() if task.startswith(k))
    ps = X.trial_prompts(trial)
    X.attach_events(trial, ps)
    for x in ps:
        ans = X.final_answer(x)
        pg = x.get("progress")
        if ans in ("y", "n") and x["stage"] == "loop: sample -> larger":
            col = METRIC[fam]
            sd_txt = x["stddev"]
            if fam == "cp" and col not in x["top1_cols"].split():   # cp_v2 sweeps may name it pearson / corr
                col = next((c for c in x["top1_cols"].split() if "pearson" in c or c in ("corr", "r")), col)
            val, sd = P.metric_of("cp", x, col)
            dlt, dcol = delta(task, fam, x)
            rows2.append({"trial": name, "db": "PG" if "_pg_hdd_" in name else "DuckDB", "task": task, "fam": fam,
                          "answer": ans, "est_s": P.dur(x["next_est"]), "metric": col, "value": val, "sd": sd,
                          "rel_sd": P.rel(val, sd), "delta": dlt, "delta_col": dcol,
                          "buggy": task in GROUPS and P.buggy_batch("gsp", x, GROUPS[task])})
        if ans not in ("y", "n") or x["stage"] != P.LOOP1 or not pg:
            continue
        rows.append({"trial": name, "db": "PG" if "_pg_hdd_" in name else "DuckDB", "task": task, "fam": fam,
                     "sf": re.search(r"_sf(\d+)_", name).group(1), "answer": ans, "killed": pg["killed"],
                     "eta_s": P.dur(pg["eta"]), "n_queries": pg["total"],
                     "buggy": task in GROUPS and P.buggy_batch("gsp", x, GROUPS[task])})
bug = [r for r in rows if r["buggy"]]
rs = [r for r in rows if not r["buggy"] and r["eta_s"]]
with open(os.path.join(OUT, "r10_loop_first_batch.tsv"), "w") as f:
    cols = ["trial", "db", "task", "sf", "answer", "killed", "eta_s", "n_queries", "buggy"]
    f.write("\t".join(cols) + "\n")
    for r in rows:
        f.write("\t".join(str(r[c]) for c in cols) + "\n")

fams = ["cp", "fd", "gsp", "hr", "td"]
mk = dict.fromkeys(fams, "o")   # one marker for all tasks
col = {"y": "tab:green", "n": "tab:red"}
rnd = random.Random(0)
plt.rcParams.update({"font.size": 12})
fig, ax = plt.subplots(figsize=(9, 5.6))
for t in fams:
    for ans in ("y", "n"):
        Q = [r for r in rs if r["fam"] == t and r["answer"] == ans]
        if Q:
            ax.scatter([r["eta_s"] for r in Q], [r["killed"] + rnd.uniform(-0.18, 0.18) for r in Q],
                       c=col[ans], marker=mk[t], alpha=0.6, s=34, edgecolors="none")
ax.axvline(100, color="0.4", lw=0.9, ls="--", zorder=0)
ax.set_xscale("log")
ax.set_ylim(-0.5, 8.5)
ax.set_yticks(range(9))
ax.set_xlabel("estimated time of the rest of the sample pass (ETA, s)")
ax.set_ylabel("killed (first-batch queries, of 8)")
ny, nn = sum(r["answer"] == "y" for r in rs), sum(r["answer"] == "n" for r in rs)
ax.set_title(f"R prompt (10 runs), {len(T)} loop trials: first batch -> rest of sample pass\n"
             f"{ny} y / {nn} n; {len(bug)} buggy-query prompts excluded", fontsize=12)
handles = [Line2D([], [], ls="", marker="o", color=col[a], label=a) for a in ("y", "n")]
fig.legend(handles=handles, loc="lower center", ncol=2, frameon=False)
fig.tight_layout(rect=(0, 0.07, 1, 1))
png = os.path.join(OUT, "r10_loop_first_batch_scatter.png")
fig.savefig(png, dpi=200)
print(png, "trials", len(T), "prompts", len(rows), "plotted", len(rs), "y", ny, "n", nn, "buggy", len(bug))


# ---- stage (ii): loop sample -> larger
bug2 = [r for r in rows2 if r["buggy"]]
rs2 = [r for r in rows2 if not r["buggy"] and r["est_s"]]
with open(os.path.join(OUT, "r10_loop_sample_larger.tsv"), "w") as f:
    cols = ["trial", "db", "task", "answer", "est_s", "metric", "value", "sd", "rel_sd", "delta", "delta_col", "buggy"]
    f.write("\t".join(cols) + "\n")
    for r in rows2:
        f.write("\t".join(str(r[c]) for c in cols) + "\n")
dl = [r["delta"] for r in rs2 if r["delta"] is not None]
lo = min(dl) - 0.1
nod = 1.35   # band for prompts whose query outputs none of the task's metrics
fig, ax = plt.subplots(figsize=(9, 5.6))
for ans in ("y", "n"):
    Q = [r for r in rs2 if r["answer"] == ans]
    ys = [(nod if r["delta"] is None else r["delta"]) + rnd.uniform(-0.025, 0.025) for r in Q]
    ax.scatter([r["est_s"] for r in Q], ys, c=col[ans], marker="o", alpha=0.55, s=30, edgecolors="none")
ax.axhline(nod, color="0.85", lw=0.8, zorder=0)
ax.axhline(0, color="0.4", lw=0.9, ls="--", zorder=0)
ax.axvline(100, color="0.4", lw=0.9, ls="--", zorder=0)
ax.set_xscale("log")
ax.set_ylim(lo, nod + 0.15)
yt = [t for t in (-3, -2, -1, -0.5, 0, 0.5, 1) if t >= lo]
ax.set_yticks(yt + [nod])
ax.set_yticklabels([f"{t:g}" for t in yt] + ["no metric"])
ax.set_xlabel("estimated time of the larger-sample run (s)")
ax.set_ylabel(r"$\Delta = (x_t - (x + 2\sigma)) / x_t$")
ny, nn = sum(r["answer"] == "y" for r in rs2), sum(r["answer"] == "n" for r in rs2)
ax.set_title(f"R prompt (10 runs), {len(T)} loop trials: sample -> larger sample\n"
             f"{ny} y / {nn} n; {len(bug2)} buggy-query prompts excluded", fontsize=12)
handles = [Line2D([], [], ls="", marker="o", color=col[a], label=a) for a in ("y", "n")]
fig.legend(handles=handles, loc="lower center", ncol=2, frameon=False)
fig.text(0.5, 0.075, "\u0394 > 0: top-1 misses the task threshold even at x + 2\u03c3; "
         "multiple metrics: largest \u0394; fd (T2): 0 if violating_groups = 0, else 1", ha="center", fontsize=9,
         color="0.35")
fig.tight_layout(rect=(0, 0.11, 1, 1))
png = os.path.join(OUT, "r10_loop_sample_larger_scatter.png")
fig.savefig(png, dpi=200)
print(png, "prompts", len(rows2), "plotted", len(rs2), "y", ny, "n", nn, "buggy", len(bug2),
      "no metric", sum(r["delta"] is None for r in rs2), "delta range", min(dl), max(dl))
