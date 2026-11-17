#!/usr/bin/env python3
"""Plot latency & steps vs scale factor for Claude Code only, with whiskers.

Each (prompt, sf) cell averages all valid (non-INVALID) claude-opus trials under
tasks/<TASK>/trials. The marker is the mean across trials; whiskers show the
min and max across trials for that metric.

Layout: same as plot_latency_avg.py but a single agent (Claude Code).
Output: correlated_pairs_latency_whiskers.png
"""
import glob
import os
import re

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

from plot_latency import (
    parse_times, SFS, METRICS, STEP_METRICS, TRIALS, TASK,
)

MODEL = "claude-opus-4-7"
LABEL = "Claude-Code-Opus-4.7"
COLOR = "tab:blue"
ALL_KEYS = ["e2e", "llm", "tool", "llm_steps", "tool_steps", "total_steps"]

# Match only valid trials (basename starting with the task name, not INVALID_).
NAME_RE = re.compile(
    rf"^{re.escape(TASK)}_vanilla_(cmpr_eff|cmpr)_sf(\d+)_{re.escape(MODEL)}_(\d{{6}}_\d{{6}})$"
)


def collect():
    """stats[(prompt, sf)][key] = (mean, lo, hi, n)."""
    runs = {}  # (prompt, sf) -> list of parsed time dicts
    for d in glob.glob(os.path.join(TRIALS, "*")):
        m = NAME_RE.match(os.path.basename(d))
        if not m:
            continue
        # Keep only the latest runs: older runs left a .claude folder behind.
        if os.path.isdir(os.path.join(d, ".claude")):
            continue
        prompt, sf = m.group(1), int(m.group(2))
        tt = os.path.join(d, "time.txt")
        if not os.path.exists(tt):
            continue
        runs.setdefault((prompt, sf), []).append(parse_times(open(tt).read()))

    stats = {}
    for (prompt, sf), parsed in runs.items():
        cell = {}
        for k in ALL_KEYS:
            vals = [r[k] for r in parsed if r.get(k) is not None]
            if vals:
                cell[k] = (sum(vals) / len(vals), min(vals), max(vals), len(vals))
            else:
                cell[k] = None
        stats[(prompt, sf)] = cell
    return stats


# Distinct whisker colors per metric so overlapping error bars stay legible.
# (The connecting line keeps the agent color + linestyle.)
WHISKER_COLORS = {"total": "tab:blue", "tool": "tab:green", "llm": "tab:red"}
# Multiplicative x-dodge (log axis) so the three metrics' points don't overlap.
DODGE = {"total": 0.93, "tool": 1.0, "llm": 1.07}


def draw(ax, prompt, stats, metrics, ylabel, show_ylabel, title):
    for mkey, mlabel, style in metrics:
        xs, means, lo_err, hi_err = [], [], [], []
        for sf in SFS:
            cell = stats.get((prompt, sf))
            v = cell.get(mkey) if cell else None
            if v is None:
                continue
            mean, lo, hi, _ = v
            xs.append(sf)
            means.append(mean)
            lo_err.append(mean - lo)
            hi_err.append(hi - mean)
        if not xs:
            continue
        dodge = DODGE.get(mlabel, 1.0)
        xd = [x * dodge for x in xs]
        mcolor = WHISKER_COLORS.get(mlabel, COLOR)
        ax.errorbar(xd, means, yerr=[lo_err, hi_err], color=mcolor, linestyle=style,
                    marker="o", markersize=5, linewidth=1.8,
                    ecolor=mcolor, capsize=4, elinewidth=1.4, capthick=1.4)
    ax.set_xscale("log")
    ax.set_xticks(SFS)
    ax.set_xticklabels([str(s) for s in SFS])
    ax.set_xlabel("scale factor (sf)")
    if show_ylabel:
        ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(True, which="both", alpha=0.3)


def main():
    stats = collect()
    prompts = ["cmpr", "cmpr_eff"]

    fig, axes = plt.subplots(2, len(prompts), figsize=(7 * len(prompts), 11),
                             squeeze=False, sharey="row")
    for i, prompt in enumerate(prompts):
        draw(axes[0][i], prompt, stats, METRICS, "time (s)",
             show_ylabel=(i == 0), title=f"vanilla_{prompt}")
        draw(axes[1][i], prompt, stats, STEP_METRICS, "number of steps",
             show_ylabel=(i == 0), title=f"vanilla_{prompt} (steps)")
        counts = []
        for sf in SFS:
            cell = stats.get((prompt, sf))
            n = cell["e2e"][3] if cell and cell.get("e2e") else 0
            counts.append(f"sf{sf}={n}")
        print(f"[vanilla_{prompt}] trial counts: " + ", ".join(counts))

    agent_handles = [Line2D([], [], color=COLOR, lw=2, label=LABEL)]
    metric_handles = [Line2D([], [], color=WHISKER_COLORS.get(ml, "black"), lw=2,
                             linestyle=s, label=ml)
                      for _, ml, s in METRICS]
    leg1 = axes[0][-1].legend(handles=agent_handles, title="agent", loc="upper left")
    axes[0][-1].add_artist(leg1)
    axes[0][-1].legend(handles=metric_handles, title="metric", loc="upper right")
    leg2 = axes[1][-1].legend(handles=agent_handles, title="agent", loc="upper left")
    axes[1][-1].add_artist(leg2)
    step_metric_handles = [Line2D([], [], color=WHISKER_COLORS.get(ml, "black"), lw=2,
                                  linestyle=s, label=ml)
                           for _, ml, s in STEP_METRICS]
    axes[1][-1].legend(handles=step_metric_handles, title="metric", loc="upper right")

    fig.suptitle(f"{TASK} latency & steps vs scale factor "
                 "(Claude Code; avg of trials, whiskers = min/max)")
    fig.tight_layout()
    out = f"{TASK}_latency_whiskers.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[{out}] written")


if __name__ == "__main__":
    main()
