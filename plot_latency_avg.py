#!/usr/bin/env python3
"""Plot latency & steps vs scale factor, averaging the two claude-opus runs.

Same layout as plot_latency.py, but each claude-opus data point is the mean of
the earlier and later runs (per metric). cmpr_eff sf100 has only one valid run
(the later one failed), so its value is just that single run. gpt-5.5 has one
run per cell, used as-is.

Output: correlated_pairs_latency_avg.png
"""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

from plot_latency import (
    parse_times, draw, AGENTS, SFS, METRICS, STEP_METRICS, TRIALS, TASK,
)

# Run folder timestamp(s) per (prompt, model, sf). Multiple -> averaged.
RUNS = {
    ("cmpr",     "claude-opus-4-7", 1):   ["260611_101551", "260619_222809"],
    ("cmpr",     "claude-opus-4-7", 10):  ["260611_140045", "260620_021016"],
    ("cmpr",     "claude-opus-4-7", 100): ["260611_195956", "260620_040327"],
    ("cmpr_eff", "claude-opus-4-7", 1):   ["260611_111755", "260620_013707"],
    ("cmpr_eff", "claude-opus-4-7", 10):  ["260617_232234", "260620_032006"],
    ("cmpr_eff", "claude-opus-4-7", 100): ["260618_002430"],  # later run failed
    ("cmpr",     "gpt-5.5", 1):   ["260611_111803"],
    ("cmpr",     "gpt-5.5", 10):  ["260611_145008"],
    ("cmpr",     "gpt-5.5", 100): ["260618_023917"],
    ("cmpr_eff", "gpt-5.5", 1):   ["260611_113131"],
    ("cmpr_eff", "gpt-5.5", 10):  ["260611_154811"],
    ("cmpr_eff", "gpt-5.5", 100): ["260618_032202"],
}

ALL_KEYS = ["e2e", "llm", "tool", "llm_steps", "tool_steps", "total_steps"]


def avg_times(prompt, model, sf, stamps):
    runs = []
    for ts in stamps:
        d = os.path.join(TRIALS, f"{TASK}_vanilla_{prompt}_sf{sf}_{model}_{ts}")
        tt = os.path.join(d, "time.txt")
        if not os.path.exists(tt):
            print(f"[warn] missing {tt}")
            continue
        runs.append(parse_times(open(tt).read()))
    out = {}
    for k in ALL_KEYS:
        vals = [r[k] for r in runs if r.get(k) is not None]
        out[k] = (sum(vals) / len(vals)) if vals else None
    return out


def collect():
    return {(p, m, sf): ("avg", avg_times(p, m, sf, stamps))
            for (p, m, sf), stamps in RUNS.items()}


def main():
    latest = collect()
    prompts = ["cmpr", "cmpr_eff"]

    fig, axes = plt.subplots(2, len(prompts), figsize=(7 * len(prompts), 11),
                             squeeze=False, sharey="row")
    for i, prompt in enumerate(prompts):
        draw(axes[0][i], prompt, latest, METRICS, "time (s)",
             show_ylabel=(i == 0), title=f"vanilla_{prompt}")
        draw(axes[1][i], prompt, latest, STEP_METRICS, "number of steps",
             show_ylabel=(i == 0), title=f"vanilla_{prompt} (steps)")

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

    fig.suptitle(f"{TASK} latency & steps vs scale factor (avg of two runs)")
    fig.tight_layout()
    out = f"{TASK}_latency_avg.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[{out}] written")


if __name__ == "__main__":
    main()
