#!/usr/bin/env python3
"""sf10 DuckDB, cp and gsp: vanilla vs noloop (ablation: duckloop without con.loop) vs duckloop.

- vanilla  = results_old/duck/sf10/<task>/ runs 0-2 (as in results/plot_sf10_loop_vs_vanilla.py),
             verdicts from results_old/duck/sf10/verdicts.tsv;
- duckloop = results/duck/sf10/<task>/ (cp: old-prompt runs 0-2; gsp: new-prompt runs 20-22),
             verdicts from results/duck/sf10/verdicts.tsv;
- noloop   = parallel_results/<task>/trials/*noloop* runs 0-2 (cp: wrap_pool_pertable_noloop, README
             from the old prompt; gsp: wrap_pool_pertable_noloop_newprompt, README from the new
             prompt), verdicts from parallel_results/<task>/noloop_verdicts.tsv.

codex gpt-5.6-sol, effort high, Arena, cmpr_budg 30 min. Times = End-to-End / LLM / Tool from each
trial's time.txt. Same visual language as results/sf10_loop_vs_vanilla.png: stacked bar (LLM bottom +
Tool top = mean end-to-end), min..max whisker, per-run dots (green = TRUE, red X = FALSE).
"""
import glob
import os
import re

import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HERE = os.path.dirname(os.path.abspath(__file__))
MODEL = "gpt-5.6-sol"
RE = {k: re.compile(rf"{k}\s*:\s*([\d.]+)s") for k in ("End-to-End", "LLM Total", "Tool Execution")}
RE_RUN = re.compile(r"_run(\d+)\.jsonl$")

TASKS = [("correlated_pairs", "cp", "old"), ("gender_spending_pattern", "gsp", "new")]
# (label, hatch, folder glob relative to ROOT, verdict file, {task: run ids})
GROUPS = [
    ("vanilla", "", "results_old/duck/sf10/{t}/{t}_vanilla_cmpr_budg_sf10_" + MODEL + "_*",
     "results_old/duck/sf10/verdicts.tsv", {"correlated_pairs": {0, 1, 2}, "gender_spending_pattern": {0, 1, 2}}),
    ("noloop", "//", "parallel_results/{t}/trials/{t}_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noloop*_sf10_" + MODEL + "_*",
     "parallel_results/{t}/noloop_verdicts.tsv", {"correlated_pairs": {0, 1, 2}, "gender_spending_pattern": {0, 1, 2}}),
    ("duckloop", "xx", "results/duck/sf10/{t}/{t}_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_sf10_" + MODEL + "_*",
     "results/duck/sf10/verdicts.tsv", {"correlated_pairs": {0, 1, 2}, "gender_spending_pattern": {20, 21, 22}}),
]
c_llm, c_tool = "#4C72B0", "#DD8452"


def verdicts(path):
    out = {}
    for line in open(path):
        if line.strip() and not line.startswith("#"):
            f, v = line.split("\t")[:2]
            out[f] = v.strip().upper() == "TRUE"
    return out


def load(task, pattern, vfile, run_ids):
    V = verdicts(os.path.join(ROOT, vfile.format(t=task)))
    rows = []
    for d in sorted(glob.glob(os.path.join(ROOT, pattern.format(t=task)))):
        rid = next((int(m.group(1)) for f in os.listdir(d) if (m := RE_RUN.search(f))), None)
        if rid not in run_ids:
            continue
        t = open(os.path.join(d, "time.txt")).read()
        e, l, o = (float(RE[k].search(t).group(1)) for k in ("End-to-End", "LLM Total", "Tool Execution"))
        rows.append((e, l, o, V[os.path.basename(d)], f"run{rid}"))
    if len(rows) != len(run_ids):
        raise RuntimeError(f"{task} {pattern}: expected runs {sorted(run_ids)}, found {len(rows)}")
    return rows


fig, axes = plt.subplots(1, 2, figsize=(13, 6))
W = 0.55
for ax, (task, short, prompt) in zip(axes, TASKS):
    groups = [(lab, hatch, load(task, pat, vf, ids[task])) for lab, hatch, pat, vf, ids in GROUPS]
    gmax = max(x[0] for _, _, rows in groups for x in rows)
    means = {}
    for xi, (lab, hatch, rows) in enumerate(groups):
        e2e = np.array([x[0] for x in rows]); llm = np.array([x[1] for x in rows])
        tool = np.array([x[2] for x in rows]); ok = np.array([x[3] for x in rows])
        ax.bar(xi, llm.mean(), W, color=c_llm, hatch=hatch, edgecolor="black", linewidth=0.7)
        ax.bar(xi, tool.mean(), W, bottom=llm.mean(), color=c_tool, hatch=hatch, edgecolor="black", linewidth=0.7)
        m = means[lab] = e2e.mean()
        ax.errorbar(xi, m, yerr=[[max(m - e2e.min(), 0)], [max(e2e.max() - m, 0)]],
                    fmt="none", ecolor="dimgray", capsize=5, alpha=0.7, zorder=5)
        jit = np.linspace(-0.16, 0.16, len(rows))
        for j, (val, good, rl) in enumerate(zip(e2e, ok, [x[4] for x in rows])):
            if good:
                ax.scatter(xi + jit[j], val, marker="o", s=50, color="#2CA02C", edgecolor="black", linewidth=0.6, zorder=6)
            else:
                ax.scatter(xi + jit[j], val, marker="X", s=85, color="#D62728", edgecolor="black", linewidth=0.6, zorder=6)
            ax.annotate(rl, (xi + jit[j], val), xytext=(0, 6), textcoords="offset points", ha="center", fontsize=6)
        ax.text(xi, m, f"mean {m:.0f}s", ha="center", va="bottom", fontsize=8, fontweight="bold")
        ax.annotate(f"{int(ok.sum())}/{len(rows)} correct", (xi, max(e2e.max(), m)), xytext=(0, 22),
                    textcoords="offset points", ha="center", fontsize=10, fontweight="bold")
    ax.set_title(f"DuckDB — {short}   (vanilla / noloop = {means['vanilla'] / means['noloop']:.2f}×, "
                 f"noloop / duckloop = {means['noloop'] / means['duckloop']:.2f}×)", fontsize=10.5)
    ax.set_xticks([0, 1, 2])
    ax.set_xticklabels(["vanilla\n(results_old)", f"noloop\n({prompt}-prompt README)", f"duckloop\n({prompt} prompt)"])
    ax.set_xlim(-0.6, 2.6)
    ax.set_ylim(0, gmax * 1.2)
    ax.grid(axis="y", alpha=0.3)
    ax.set_ylabel("time (sec)")

fig.legend(handles=[
    Patch(facecolor=c_llm, edgecolor="black", label="LLM time"),
    Patch(facecolor=c_tool, edgecolor="black", label="Tool time"),
    Patch(facecolor="white", edgecolor="black", hatch="//", label="noloop (con.loop removed)"),
    Patch(facecolor="white", edgecolor="black", hatch="xx", label="duckloop"),
    Line2D([0], [0], marker="o", color="w", markerfacecolor="#2CA02C", markeredgecolor="black", markersize=9, label="run: TRUE"),
    Line2D([0], [0], marker="X", color="w", markerfacecolor="#D62728", markeredgecolor="black", markersize=10, label="run: FALSE"),
    Patch(facecolor="none", edgecolor="none", label="whisker = min..max end-to-end"),
], loc="lower center", ncol=7, framealpha=0.9, fontsize=8.5, bbox_to_anchor=(0.5, -0.01))
fig.suptitle("sf10 DuckDB: vanilla vs noloop (duckloop without con.loop) vs duckloop — Codex (GPT-5.6-Sol)\n"
             "(Arena, effort high, cmpr_budg 30 min, 3 runs each; vanilla & duckloop = the runs in results/sf10_loop_vs_vanilla.png)",
             fontsize=12)
fig.tight_layout(rect=(0, 0.07, 1, 0.93))
out = os.path.join(HERE, "sf10_noloop_vs_loop_vs_vanilla.png")
fig.savefig(out, dpi=150, bbox_inches="tight")
print(f"saved {out}")
