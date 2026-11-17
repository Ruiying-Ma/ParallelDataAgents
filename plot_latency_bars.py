#!/usr/bin/env python3
"""Stacked-bar end-to-end latency plot (LLM time + Tool execution time) across the
trials of a task: Claude (opus-4-7) on the left, Codex (gpt-5.5) on the right,
each across {cmpr, cmpr_eff, cmpr_budg, duckloop} x {sf1, sf10, sf100}.

Each bar stacks LLM time (bottom) and Tool execution time (top); the total (E2E)
is annotated on top and the LLM/Tool share is printed inside each segment. Failed
trials (no time.txt / no trace) are left blank with a ✗.

ONE BAR PER TRIAL FOLDER — sf100 replicates (multiple runs of the same config)
each get their own bar, labeled with their run id (r0/r1/…) and judged
individually. Latency numbers are read from each trial's time.txt (refresh with
rerun_parse_trace.py first).

Usage: python plot_latency_bars.py [TASK]   (default: gender_spending_pattern)
Output: tasks/<TASK>/reports/latency.png
"""
import os
import re
import sys
import glob

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
from matplotlib.lines import Line2D

REPO = os.path.dirname(os.path.abspath(__file__))
TASK = sys.argv[1] if len(sys.argv) > 1 else "gender_spending_pattern"
TRIALS = os.path.join(REPO, "tasks", TASK, "trials")

SFS = [1, 10, 100]
# Conditions plotted per agent. cmpr/cmpr_eff/cmpr_budg are --mode vanilla
# prompt variants; "duckloop" is --mode duckloop (the mat_perm/para/topk run).
PROMPTS = ["cmpr", "cmpr_eff", "cmpr_budg", "duckloop"]
# Conditions whose unrun (no-data) cells are dropped instead of shown as blank bars.
# cmpr / cmpr_eff keep their full sf grid (blanks mark genuine failures, e.g. OOM);
# cmpr_budg and duckloop have only sf100 runs, so their unrun sf cells are omitted.
SPARSE_PROMPTS = {"cmpr_budg", "duckloop"}
AGENTS = [  # (model token, display label)
    ("claude-opus-4-7", "Claude (opus-4-7)"),
    ("gpt-5.5",         "Codex (gpt-5.5)"),
]
LLM_COLOR = "#5c6bc0"   # indigo
TOOL_COLOR = "#ef6c00"  # orange

# Trials are folder-stamped (no run id in the name), so PASS / run-id are keyed by
# the folder timestamp (group 5 of NAME_RE, e.g. "260630_112636"), which is unique
# per trial. PASS_TS = runs that recovered the ground-truth grouping (item-price
# median split × store/online channel) with a non-gender-derived attribute and
# passed max_diff>45 & TV>95. Anything not listed defaults to ✗.
PASS_TS = {
    "260625_230201",  # claude cmpr_eff   sf1          (channel_store × price<median)
    "260626_055225",  # claude cmpr_eff   sf100        (is_store × price_tier_high)
    "260629_184105",  # claude cmpr_budg  sf100 1h r0  (is_store × is_high_price_item)
    "260630_112636",  # claude cmpr_budg  sf100 30m r3 (is_store × i_current_price>4.17)
    "260701_183715",  # claude cmpr_budg  sf100 1h r5  (is_store × i_current_price>=4.24)
    "260630_000713",  # claude duckloop   sf100 r0     (is_store × is_cheap_item)
}
# Run id per timestamp, for configs that have >1 sf100 run (shown as r0/r1/… in the
# label). Folders not listed are the sole run of their config → no run tag.
RUN_ID = {
    "260626_041628": 0, "260630_082521": 1,   # cmpr      sf100
    "260629_184105": 0, "260630_095014": 2,   # cmpr_budg sf100 (1h)
    "260701_165754": 4, "260701_183715": 5,   # cmpr_budg sf100 (1h)
    "260629_212427": 1, "260630_112636": 3,   # cmpr_budg sf100 (30m)
    "260630_000713": 0, "260630_130353": 1,   # duckloop  sf100
}

# Match either a vanilla prompt variant (group 1) or the duckloop mode (group 2).
NAME_RE = re.compile(
    rf"^{re.escape(TASK)}_(?:vanilla_(cmpr_eff|cmpr_budg|cmpr)|(duckloop))_sf(\d+)_(claude-opus-4-7|gpt-5\.5)_(\d{{6}}_\d{{6}})$"
)


def parse_times(txt):
    def g(p):
        m = re.search(p, txt)
        return float(m.group(1)) if m else None
    return {
        "e2e":  g(r"End-to-End\s*:\s*([\d.]+)s"),
        "llm":  g(r"LLM Total\s*:\s*([\d.]+)s"),
        "tool": g(r"Tool Execution\s*:\s*([\d.]+)s"),
    }


def read_budget(trial_dir):
    """cmpr_budg time limit as a short label (e.g. '1h','30m') from task.md, else None."""
    tm = os.path.join(trial_dir, "task.md")
    if not os.path.isfile(tm):
        return None
    m = re.search(r"finish your task within\s+([^.\n]+)", open(tm).read())
    if not m:
        return None
    s = m.group(1).strip().lower()
    s = (s.replace("minutes", "m").replace("minute", "m")
           .replace("hours", "h").replace("hour", "h").replace(" ", ""))
    return s


def collect():
    """entries[(model, prompt, sf, ts)] = {'times':..., 'budget':...}; one per
    trial folder that has a time.txt (i.e. that produced timing)."""
    entries = {}
    for d in glob.glob(os.path.join(TRIALS, "*")):
        m = NAME_RE.match(os.path.basename(d))
        if not m:
            continue
        prompt = m.group(1) or m.group(2)        # vanilla prompt, or "duckloop"
        sf, model, ts = int(m.group(3)), m.group(4), m.group(5)
        tt = os.path.join(d, "time.txt")
        if not os.path.isfile(tt):
            continue
        entries[(model, prompt, sf, ts)] = {
            "times": parse_times(open(tt).read()),
            "budget": read_budget(d),
        }
    return entries


def main():
    data = collect()

    # Column order: per agent, iterate prompts then sfs; within each (prompt,sf),
    # emit ONE column per trial folder (replicates → adjacent bars, sorted by
    # budget then timestamp). cmpr / cmpr_eff additionally emit a blank column for
    # an sf cell that produced no run (genuine failure, e.g. codex sf100 OOM);
    # SPARSE_PROMPTS (cmpr_budg, duckloop) skip their unrun sf cells entirely.
    cols = []  # (model, prompt, sf, ts, budget)
    for model, _ in AGENTS:
        for prompt in PROMPTS:
            for sf in SFS:
                runs = sorted(
                    ((ts, e["budget"]) for (mm, pp, ss, ts), e in data.items()
                     if mm == model and pp == prompt and ss == sf),
                    key=lambda x: (x[1] or "", x[0]))
                if runs:
                    cols += [(model, prompt, sf, ts, b) for ts, b in runs]
                elif prompt not in SPARSE_PROMPTS:
                    cols.append((model, prompt, sf, None, None))  # blank grid cell

    xs = list(range(len(cols)))
    llm_vals, tool_vals, e2e_vals = [], [], []
    for (model, prompt, sf, ts, budget) in cols:
        e = data.get((model, prompt, sf, ts)) if ts else None
        t = e["times"] if e else None
        if t and t["llm"] is not None and t["tool"] is not None:
            llm_vals.append(t["llm"])
            tool_vals.append(t["tool"])
            e2e_vals.append(t["e2e"] if t["e2e"] is not None else t["llm"] + t["tool"])
        else:
            llm_vals.append(0.0)
            tool_vals.append(0.0)
            e2e_vals.append(None)  # failed / missing -> blank bar

    fig, ax = plt.subplots(figsize=(max(14, 1.15 * len(cols) + 3), 8))
    width = 0.72
    top = max(e2e_vals_clean(e2e_vals)) * 1.12
    mark_dy = top * 0.045  # gap between the total label and the ✓/✗ mark
    for i, (x, e2e) in enumerate(zip(xs, e2e_vals)):
        ts = cols[i][3]
        ok = ts in PASS_TS
        mark, mcolor = ("✓", "green") if ok else ("✗", "red")
        if e2e is None:
            # failed run (no bar): mark a red cross just above the axis
            ax.text(x, top * 0.02, mark, ha="center", va="bottom",
                    color=mcolor, fontsize=15, fontweight="bold")
            continue
        lv, tv = llm_vals[i], tool_vals[i]
        ax.bar(x, lv, width, color=LLM_COLOR)
        ax.bar(x, tv, width, bottom=lv, color=TOOL_COLOR)
        # total on top
        ax.text(x, e2e + top * 0.012, f"{round(e2e)}s",
                ha="center", va="bottom", fontsize=9)
        # ✓/✗ correctness mark above the total label
        ax.text(x, e2e + mark_dy, mark, ha="center", va="bottom",
                color=mcolor, fontsize=15, fontweight="bold")
        # share labels inside each segment (skip tiny ones)
        if lv > 0:
            ax.text(x, lv / 2, f"{round(100*lv/e2e)}%", ha="center", va="center",
                    color="white", fontsize=9, fontweight="bold")
        if tv > 0:
            ax.text(x, lv + tv / 2, f"{round(100*tv/e2e)}%", ha="center", va="center",
                    color="white", fontsize=9, fontweight="bold")

    # x tick labels: agent / prompt / sf (+ budget for cmpr_budg, + run tag for
    # replicated configs) on three lines
    def label(model, prompt, sf, ts, budget):
        agent = "claude" if model == "claude-opus-4-7" else "codex"
        rid = RUN_ID.get(ts)
        suffix = f" ({budget})" if budget else ""
        runtag = f" r{rid}" if rid is not None else ""
        return f"{agent}\n{prompt}\nsf{sf}{suffix}{runtag}"

    labels = [label(*c) for c in cols]
    ax.set_xticks(xs)
    ax.set_xticklabels(labels, fontsize=9)
    ax.set_ylabel("Latency (seconds)")
    ax.set_xlim(-0.7, len(cols) - 0.3)

    # divider between the Claude cols (first) and Codex cols (second)
    n_claude = sum(1 for c in cols if c[0] == AGENTS[0][0])
    n_codex = len(cols) - n_claude
    ax.set_ylim(0, top)
    if n_claude and n_codex:
        ax.axvline(n_claude - 0.5, color="gray", linestyle="--", alpha=0.6)
    if n_claude:
        ax.text((n_claude - 1) / 2, top * 0.96, AGENTS[0][1], ha="center", va="top",
                fontsize=13, fontweight="bold")
    if n_codex:
        ax.text(n_claude + (n_codex - 1) / 2, top * 0.96, AGENTS[1][1], ha="center",
                va="top", fontsize=13, fontweight="bold")

    legend = [Patch(facecolor=LLM_COLOR, label="LLM time"),
              Patch(facecolor=TOOL_COLOR, label="Tool execution time"),
              Line2D([], [], marker="$✓$", color="green", linestyle="None",
                     markersize=12, label="correct answer"),
              Line2D([], [], marker="$✗$", color="red", linestyle="None",
                     markersize=12, label="wrong / no answer")]
    ax.legend(handles=legend, loc="upper left", fontsize=11)

    n_trials = len(cols)
    ax.set_title(f"{TASK} — End-to-End latency (LLM + Tool) across {n_trials} trials",
                 fontsize=14, fontweight="bold")

    fig.tight_layout()
    out_dir = os.path.join(REPO, "tasks", TASK, "reports")
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, "latency.png")
    fig.savefig(out, dpi=150)
    plt.close(fig)

    missing = [label(*c).replace("\n", "/")
               for c, e in zip(cols, e2e_vals) if e is None]
    print(f"[{out}] written — {n_trials} bars")
    if missing:
        print(f"  blank (failed/missing): {missing}")


def e2e_vals_clean(vals):
    return [v for v in vals if v is not None] or [1.0]


if __name__ == "__main__":
    main()
