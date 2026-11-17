#!/usr/bin/env python3
"""Plot latency (total / tool / llm) vs scale factor for a task's experiments.

One PNG per prompt variant. x=sf (log), y=time(s), color=agent, line style:
solid=total, dashed=tool, dotted=llm. Missing/invalid cells are left blank
(NaN -> gap). When a (agent,prompt,sf) cell has multiple runs, the latest
(by finish timestamp in the folder name) is used.

Usage: python plot_latency.py [TASK]   (TASK defaults to correlated_pairs)
"""
import re
import sys
import glob
import os
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

TASK = sys.argv[1] if len(sys.argv) > 1 else "correlated_pairs"
TRIALS = f"tasks/{TASK}/trials"
SFS = [1, 10, 100]
AGENTS = [  # (model token in folder, display label, color)
    ("claude-opus-4-7", "Claude-Code-Opus-4.7", "tab:blue"),
    ("gpt-5.5",         "Codex-GPT-5.5",        "tab:orange"),
]
METRICS = [  # (key, display, linestyle)
    ("e2e",  "total", "-"),
    ("tool", "tool",  "--"),
    ("llm",  "llm",   ":"),
]
STEP_METRICS = [  # (key, display, linestyle)
    ("total_steps", "total", "-"),
    ("tool_steps",  "tool",  "--"),
    ("llm_steps",   "llm",   ":"),
]
NAME_RE = re.compile(
    rf"{re.escape(TASK)}_vanilla_(cmpr_eff|cmpr)_sf(\d+)_(claude-opus-4-7|gpt-5\.5)_(\d{{6}}_\d{{6}})$"
)


def parse_times(txt):
    def g(p):
        m = re.search(p, txt)
        return float(m.group(1)) if m else None
    def gi(p):
        m = re.search(p, txt)
        return int(m.group(1)) if m else None
    llm_steps = gi(r"LLM steps\s*:\s*(\d+)")
    tool_steps = gi(r"Tool steps\s*:\s*(\d+)")
    total_steps = (llm_steps + tool_steps) if (llm_steps is not None and tool_steps is not None) else None
    return {
        "e2e":  g(r"End-to-End\s*:\s*([\d.]+)s"),
        "llm":  g(r"LLM Total\s*:\s*([\d.]+)s"),
        "tool": g(r"Tool Execution\s*:\s*([\d.]+)s"),
        "llm_steps":   llm_steps,
        "tool_steps":  tool_steps,
        "total_steps": total_steps,
    }


def collect():
    # latest[(prompt, model, sf)] = (ts, times)
    latest = {}
    for d in glob.glob(os.path.join(TRIALS, "*")):
        m = NAME_RE.match(os.path.basename(d))
        if not m:
            continue
        prompt, sf, model, ts = m.group(1), int(m.group(2)), m.group(3), m.group(4)
        tt = os.path.join(d, "time.txt")
        if not os.path.exists(tt):
            continue
        times = parse_times(open(tt).read())
        key = (prompt, model, sf)
        if key not in latest or ts > latest[key][0]:
            latest[key] = (ts, times)
    return latest


def draw(ax, prompt, latest, metrics, ylabel, show_ylabel, title):
    for model, label, color in AGENTS:
        for mkey, mlabel, style in metrics:
            ys = []
            for sf in SFS:
                cell = latest.get((prompt, model, sf))
                v = cell[1][mkey] if cell else None
                ys.append(v if v is not None else float("nan"))
            ax.plot(SFS, ys, color=color, linestyle=style, marker="o", linewidth=1.8, markersize=5)
    ax.set_xscale("log")
    ax.set_xticks(SFS)
    ax.set_xticklabels([str(s) for s in SFS])
    ax.set_xlabel("scale factor (sf)")
    if show_ylabel:
        ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(True, which="both", alpha=0.3)


def main():
    latest = collect()
    order = ["cmpr", "cmpr_eff"]
    prompts = [p for p in order if any(k[0] == p for k in latest)]
    prompts += sorted({k[0] for k in latest if k[0] not in prompts})
    if not prompts:
        print("[plot] no data")
        return

    # One figure: 2 rows x len(prompts) cols. Top row = latency, bottom = steps.
    # Each row shares its own y-range (sharey per row).
    fig, axes = plt.subplots(2, len(prompts), figsize=(7 * len(prompts), 11),
                             squeeze=False, sharey="row")
    for i, prompt in enumerate(prompts):
        draw(axes[0][i], prompt, latest, METRICS, "time (s)",
             show_ylabel=(i == 0), title=f"vanilla_{prompt}")
        draw(axes[1][i], prompt, latest, STEP_METRICS, "number of steps",
             show_ylabel=(i == 0), title=f"vanilla_{prompt} (steps)")
        drawn = [(model, sf) for model, _, _ in AGENTS for sf in SFS
                 if latest.get((prompt, model, sf))]
        print(f"[vanilla_{prompt}] cells with data: {drawn}")

    # Legends placed in the rightmost subplots (most headroom under the shared range).
    agent_handles = [Line2D([], [], color=c, lw=2, label=l) for _, l, c in AGENTS]
    metric_handles = [Line2D([], [], color="black", lw=2, linestyle=s, label=ml)
                      for _, ml, s in METRICS]
    leg1 = axes[0][-1].legend(handles=agent_handles, title="agent", loc="upper left")
    axes[0][-1].add_artist(leg1)
    axes[0][-1].legend(handles=metric_handles, title="metric", loc="upper right")
    leg2 = axes[1][-1].legend(handles=agent_handles, title="agent", loc="upper left")
    axes[1][-1].add_artist(leg2)
    step_metric_handles = [Line2D([], [], color="black", lw=2, linestyle=s, label=ml)
                           for _, ml, s in STEP_METRICS]
    axes[1][-1].legend(handles=step_metric_handles, title="metric", loc="upper right")

    fig.suptitle(f"{TASK} latency & steps vs scale factor")
    fig.tight_layout()
    out = f"{TASK}_latency.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[{out}] written — {len(prompts)} prompt(s) x 2 rows (latency + steps)")


if __name__ == "__main__":
    main()
