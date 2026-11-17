#!/usr/bin/env python3
"""Latency vs sampling params: the duckloop sampling-size ablation (results_ablation/sampling_param/).

One panel per task (correlated_pairs, fd_hard; DuckDB sf10, 3 runs per setting). x = sample size relative to
the default (÷5 / ×1 / ×5 of the small/large sample tiers and the prefix sub-sample); y = seconds from each
trial's time.txt. Dots = runs, line = mean; End-to-End and Tool Execution. Hollow dots = verdict FALSE.
Writes results_ablation/sampling_param/latency_vs_sampling.png.
"""
import glob
import os
import re

import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
D = os.path.join(ROOT, "results_ablation", "sampling_param")
SETTINGS = [("div5", "÷5\n20k / 200k\nsub 2k / 20k"), ("x1", "×1 (default)\n100k / 1M\nsub 10k / 100k"),
            ("x5", "×5\n500k / 5M\nsub 50k / 500k")]
TASKS = [("correlated_pairs", "correlated_pairs"), ("fd_hard", "fd_hard")]
SERIES = [("End-to-End", "#2a78d6", "End-to-End"), ("Tool Execution", "#eb6834", "Tool time")]
INK, INK2, GRID, SURF = "#0b0b0b", "#52514e", "#e6e5e0", "#fcfcfb"


def times(t):
    s = open(os.path.join(t, "time.txt")).read()
    return {k: float(re.search(k + r"\s*:\s*([\d.]+)s", s).group(1)) for k in ("End-to-End", "Tool Execution")}


def verdicts(task):
    v = {}
    for f in glob.glob(os.path.join(D, task, "verdicts_*.tsv")):
        for line in open(f):
            if line.startswith("#") or not line.strip():
                continue
            c = line.rstrip("\n").split("\t")
            name = os.path.basename(c[0])
            v[name] = c[2] if len(c) > 2 and c[2] in ("TRUE", "FALSE") else c[1]
    return v


def main():
    ymax = [0.0]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.8), sharey=True, facecolor=SURF)
    for ax, (task, title) in zip(axes, TASKS):
        ax.set_facecolor(SURF)
        V = verdicts(task)
        for si, (key, color, label) in enumerate(SERIES):
            means = []
            for xi, (s, _) in enumerate(SETTINGS):
                pts = []
                for ri, t in enumerate(sorted(glob.glob(os.path.join(D, task, s, "*")))):
                    y = times(t)[key]
                    pts.append(y)
                    ok = V.get(os.path.basename(t), "TRUE") == "TRUE"
                    x = xi + (si - 0.5) * 0.18 + (ri - 1) * 0.035   # small jitter: runs don't hide each other
                    ymax[0] = max(ymax[0], y)
                    ax.scatter([x], [y], s=46, zorder=3, facecolor=color if ok else SURF,
                               edgecolor=color if not ok else SURF, linewidth=1.8 if not ok else 1.2)
                    if not ok and si == 0:
                        ax.annotate("FALSE", (x, y), xytext=(-8, 0), textcoords="offset points",
                                    ha="right", va="center", fontsize=8, color=INK2)
                means.append(sum(pts) / len(pts))
            xs = [xi + (si - 0.5) * 0.18 for xi in range(len(SETTINGS))]
            ax.plot(xs, means, color=color, linewidth=2, zorder=2)
            ax.annotate(f"{label}\n(mean {means[-1]:.0f} s)", (xs[-1], means[-1]), xytext=(10, 0),
                        textcoords="offset points", va="center", fontsize=8.5, color=INK)
        ax.set_xticks(range(len(SETTINGS)), [l for _, l in SETTINGS], fontsize=8.5, color=INK2)
        ax.set_xlim(-0.45, len(SETTINGS) - 1 + 0.75)
        ax.set_title(title, fontsize=11, color=INK, loc="left")
        ax.grid(axis="y", color=GRID, linewidth=0.8)
        ax.set_axisbelow(True)
        for sp in ("top", "right"):
            ax.spines[sp].set_visible(False)
        for sp in ("left", "bottom"):
            ax.spines[sp].set_color(GRID)
        ax.tick_params(colors=INK2, labelsize=8.5)
    axes[0].set_ylim(0, ymax[0] * 1.08)
    axes[0].set_ylabel("seconds (time.txt)", fontsize=9, color=INK2)
    handles = [plt.Line2D([], [], color=c, marker="o", linewidth=2, label=l) for _, c, l in SERIES]
    handles.append(plt.Line2D([], [], color=INK2, marker="o", markerfacecolor=SURF, linewidth=0,
                              label="run with verdict FALSE"))
    fig.legend(handles=handles, loc="upper right", ncol=3, frameon=False, fontsize=8.5)
    fig.suptitle("duckloop latency vs sample size (DuckDB sf10, 3 runs per setting; line = mean)",
                 x=0.01, ha="left", fontsize=11.5, color=INK)
    fig.text(0.01, 0.005, "x: small / large sample-tier rows (cp: per table; fd_hard: store_sales) and prefix "
             "sub-sample. cp uses the old prompt, fd_hard the new one.", fontsize=7.5, color=INK2)
    fig.tight_layout(rect=(0, 0.03, 1, 0.92))
    out = os.path.join(D, "latency_vs_sampling.png")
    fig.savefig(out, dpi=160, facecolor=SURF)
    print(out)


if __name__ == "__main__":
    main()
