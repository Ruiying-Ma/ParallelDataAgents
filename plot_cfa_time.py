#!/usr/bin/env python3
"""End-to-end time chart for cust_fulfillment_analysis (codex gpt-5.5), mean
across 3 runs per (variant, sf), matching parallel_results style. Shows cmpr_eff
and cmpr_budg side by side, with the cmpr_budg time-limit (red line)."""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

# per-run (LLM, Tool) seconds
CMPR_EFF = {
    "sf1":  [(430.5, 2188.7), (359.6, 884.2), (283.3, 555.9)],
    "sf10": [(370.5, 1287.7), (247.5, 1703.1), (451.9, 1549.0)],
}
CMPR_BUDG = {
    "sf10": [(203.3, 318.1), (230.2, 678.0), (256.8, 1627.3)],
}
BUDGET_LIMIT = {"sf10": 15 * 60}   # cmpr_budg 15-min budget -> 900s

groups = ["sf1", "sf10"]
BLUE, ORANGE, GRAY, RED = "#4C72B0", "#DD8452", "#555555", "#D62728"
W = 0.38

fig, ax = plt.subplots(figsize=(7.2, 5.4))
x = np.arange(len(groups))

def draw(xc, runs, hatch):
    llm = np.mean([r[0] for r in runs]); tool = np.mean([r[1] for r in runs])
    totals = [a + b for a, b in runs]; tmin, tmax, tmean = min(totals), max(totals), np.mean(totals)
    ax.bar(xc, llm, W, color=BLUE, edgecolor="black", linewidth=0.7, hatch=hatch, zorder=2)
    ax.bar(xc, tool, W, bottom=llm, color=ORANGE, edgecolor="black", linewidth=0.7, hatch=hatch, zorder=2)
    ax.plot([xc, xc], [tmin, tmax], color=GRAY, lw=1.4, zorder=3)
    for yy in (tmin, tmax):
        ax.plot([xc - 0.06, xc + 0.06], [yy, yy], color=GRAY, lw=1.4, zorder=3)
    ax.text(xc, tmax + 45, f"{tmean:.0f}s", ha="center", va="bottom", fontsize=10, zorder=4)

for i, sf in enumerate(groups):
    if sf in CMPR_EFF:
        draw(x[i] - 0.21, CMPR_EFF[sf], None)
    if sf in CMPR_BUDG:
        draw(x[i] + 0.21, CMPR_BUDG[sf], "////")
    if sf in BUDGET_LIMIT:   # red time-limit line spanning this group
        ax.plot([x[i] - 0.44, x[i] + 0.44], [BUDGET_LIMIT[sf]] * 2, color=RED, lw=2.6, zorder=5)

ax.set_xticks(x); ax.set_xticklabels(groups)
ax.set_xlabel("scale factor (sf)"); ax.set_ylabel("time (sec)")
ax.set_title("cust_fulfillment_analysis  (codex gpt-5.5, mean of 3 runs)\n"
             "cmpr_budg limit: sf10 = 15 min")
ax.set_ylim(0, 2950)
ax.grid(axis="y", linestyle="-", alpha=0.3, zorder=0)
handles = [
    plt.Rectangle((0, 0), 1, 1, color=BLUE, ec="black"),
    plt.Rectangle((0, 0), 1, 1, color=ORANGE, ec="black"),
    plt.Rectangle((0, 0), 1, 1, fc="white", ec="black"),
    plt.Rectangle((0, 0), 1, 1, fc="white", ec="black", hatch="////"),
    plt.Line2D([0], [0], color=RED, lw=2.6),
    plt.Line2D([0], [0], color=GRAY, lw=1.4),
]
labels = ["LLM time", "Tool time", "cmpr_eff", "cmpr_budg", "time limit", "whiskers = min..max total"]
ax.legend(handles, labels, loc="upper center", ncol=2, fontsize=8.5, framealpha=0.95)
fig.suptitle("End-to-end time (LLM + tool) per task, mean across runs", fontsize=12, y=1.005)
fig.tight_layout()
out = "parallel_results/time_cust_fulfillment_analysis.png"
fig.savefig(out, dpi=140, bbox_inches="tight")
print("saved", out)
