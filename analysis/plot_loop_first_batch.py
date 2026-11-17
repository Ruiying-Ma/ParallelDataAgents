#!/usr/bin/env python3
"""loop: first batch -> rest of the sample pass, one dot per [Y/N] prompt (results_main sf10 loop trials):
x = printed ETA of the remaining sample-pass queries, y = `killed` in the last progress row above the prompt
(first-batch queries killed by the per-query limit, of 8). Prompts whose first batch shows a query bug
(probe_decisions.buggy_batch: gsp NULL bin, n_groups > 4) are excluded. y green / n red, marker = task. Small vertical
jitter so the stacked killed = 0 dots stay visible. Companion of probe_decisions_loop_tier_scatter.png."""
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import probe_decisions as P  # noqa: E402

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402

rows = P.collect()
rs = [r for r in rows if r["stage"] == P.LOOP1 and r["eta_s"] and r["killed"] is not None]
bug = [r for r in rs if r["buggy"]]
rs = [r for r in rs if not r["buggy"]]   # exclude sweeps whose first batch shows a query bug (gsp NULL bin)
tasks = sorted({r["task"] for r in rows})
mk = dict(zip(tasks, ["o", "s", "^", "D", "v", "P"]))
col = {"y": "tab:green", "n": "tab:red"}
rnd = random.Random(0)
fig, ax = plt.subplots(figsize=(7.5, 5))
for t in tasks:
    for ans in ("y", "n"):
        Q = [r for r in rs if r["task"] == t and r["answer"] == ans]
        if Q:
            ax.scatter([r["eta_s"] for r in Q], [r["killed"] + rnd.uniform(-0.18, 0.18) for r in Q],
                       c=col[ans], marker=mk[t], alpha=0.65, s=34, edgecolors="none")
ax.axvline(100, color="0.4", lw=0.9, ls="--", zorder=0)
ax.set_xscale("log")
ax.set_ylim(-0.5, 8.5)
ax.set_yticks(range(9))
ax.set_xlabel("estimated time of the rest of the sample pass (ETA, s)")
ax.set_ylabel("killed (first-batch queries, of 8)")
ny, nn = sum(r["answer"] == "y" for r in rs), sum(r["answer"] == "n" for r in rs)
ax.set_title(f"loop: first batch -> rest of sample pass ({ny} y / {nn} n; "
             f"{len(bug)} buggy-query prompts excluded)", fontsize=10)
handles = [Line2D([], [], ls="", marker="o", color=col[a], label=a) for a in ("y", "n")] + \
          [Line2D([], [], ls="", marker=mk[t], color="0.3", label=t) for t in tasks]
fig.legend(handles=handles, loc="lower center", ncol=4, fontsize=8, frameon=False)
fig.tight_layout(rect=(0, 0.1, 1, 1))
out = os.path.join(P.RM, "probe_decisions_loop_first_batch_scatter.png")
fig.savefig(out, dpi=130)
print(out, len(rs), ny, nn)
for r in bug:
    print("EXCLUDED", r["db"], r["task"], r["run"], r["answer"], r["killed"], round(r["eta_s"], 2), r["n_queries"])
for r in sorted(rs, key=lambda r: (r["answer"], -r["killed"])):
    if r["answer"] == "n" or r["killed"]:
        print(r["db"], r["task"], r["run"], r["answer"], r["killed"], round(r["eta_s"], 2), r["n_queries"])
