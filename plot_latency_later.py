#!/usr/bin/env python3
"""Plot latency & steps vs scale factor for the LATER claude-opus runs.

Same layout as plot_latency.py / correlated_pairs_latency.png, but for the
second (later) batch of claude-opus experiments (260619-260620). gpt-5.5 has a
single run per cell, so its lines are identical to the earlier plot. The later
cmpr_eff sf100 run failed (e2e ~2.3s), so it is left blank (the exception).

Output: correlated_pairs_latency_later.png
"""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

from plot_latency import (
    parse_times, draw, AGENTS, SFS, METRICS, STEP_METRICS, TRIALS, TASK,
)

# Explicit run folder (timestamp suffix) per (prompt, model, sf).
# claude-opus -> the LATER batch; cmpr_eff sf100 has no valid later run (None).
RUNS = {
    ("cmpr",     "claude-opus-4-7", 1):   "260619_222809",
    ("cmpr",     "claude-opus-4-7", 10):  "260620_021016",
    ("cmpr",     "claude-opus-4-7", 100): "260620_040327",
    ("cmpr_eff", "claude-opus-4-7", 1):   "260620_013707",
    ("cmpr_eff", "claude-opus-4-7", 10):  "260620_032006",
    ("cmpr_eff", "claude-opus-4-7", 100): None,  # later run failed -> blank
    # gpt-5.5: single run per cell (same as earlier plot)
    ("cmpr",     "gpt-5.5", 1):   "260611_111803",
    ("cmpr",     "gpt-5.5", 10):  "260611_145008",
    ("cmpr",     "gpt-5.5", 100): "260618_023917",
    ("cmpr_eff", "gpt-5.5", 1):   "260611_113131",
    ("cmpr_eff", "gpt-5.5", 10):  "260611_154811",
    ("cmpr_eff", "gpt-5.5", 100): "260618_032202",
}


def collect():
    latest = {}
    for (prompt, model, sf), ts in RUNS.items():
        if ts is None:
            continue
        d = os.path.join(TRIALS, f"{TASK}_vanilla_{prompt}_sf{sf}_{model}_{ts}")
        tt = os.path.join(d, "time.txt")
        if not os.path.exists(tt):
            print(f"[warn] missing {tt}")
            continue
        latest[(prompt, model, sf)] = (ts, parse_times(open(tt).read()))
    return latest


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

    fig.suptitle(f"{TASK} latency & steps vs scale factor (later runs)")
    fig.tight_layout()
    out = f"{TASK}_latency_later.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[{out}] written")


if __name__ == "__main__":
    main()
