#!/usr/bin/env python3
"""How the agents' y / n answers at the duckloop / pgloop [Y/N] prompts relate to what the probe printed.

Uses the prompts of analysis/extract_probe_answers.py (results_main/{duck,pg}/sf10 loop trials).

(1) execute: sample -> larger, execute: larger -> full, loop: sample -> larger:
    est_s        the printed estimated time of the next stage, in seconds
    est_ratio    est_s / the elapsed time printed for the current stage (execute prompts)
    budget_used  (prompt time - trial start) / the task's time limit ("within N minutes")
    metric       the task's target metric (cp abs_pearson, fd_hard violating_groups, gsp avg_diff, hr_v2 purity,
                 td_a explanatory_power) in the top-1 row, and its stddev across the 5 samples
    rel_sd       stddev / |top-1 value| (0 when both are 0; inf when only the value is 0). For multi-row results
                 (stddev printed as a per-row min-max range) the range's upper end.
(2) loop: first batch -> rest: killed (first-batch queries killed by the per-query limit, of 8) and the ETA.
Per (stage, task): y vs n medians and AUC = P(value at a y prompt > value at an n prompt) (ties 1/2):
0.5 = no relation; > 0.5 = larger values go with y. Descriptive only: few prompts per cell, and the prompts of
one trial come from one agent session (not independent).
Writes results_main/probe_decisions.md (+ .tsv, + probe_decisions_<task>.png scatter plots).
"""
import glob
import math
import os
import re
import statistics
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import extract_probe_answers as X  # noqa: E402
from count_loop_queries import RM, _epoch  # noqa: E402

METRIC = {"cp": "abs_pearson", "fd_hard": "violating_groups", "gsp": "avg_diff", "hr_v2": "purity",
          "td_a": "explanatory_power"}
STAGES = ["execute: sample -> larger", "execute: larger -> full", "loop: sample -> larger"]
LOOP1 = "loop: first batch -> rest of sample pass"
UNIT = {"ms": 1e-3, "s": 1, "sec": 1, "min": 60, "h": 3600, "hr": 3600}


def dur(s):
    m = re.search(r"([\d.,]+)\s*(ms|s|sec|min|h|hr)\b", s or "")
    return float(m.group(1).replace(",", "")) * UNIT[m.group(2)] if m else None


def num(s):
    try:
        v = float(s.replace(",", "").rstrip("."))
        return v if math.isfinite(v) else None
    except (ValueError, AttributeError):
        return None


def metric_of(task, x, col=None):
    """(top-1 value, stddev) of a column (default: the task's metric), or (None, None) when the query does not
    output it."""
    col = col or METRIC[task]
    sd_txt = x["stddev"]
    m = re.search(rf"\b{col} = ([-\d.e+]+)(?:[–-]([-\d.e+]+))?", sd_txt)
    sd = None
    if m:
        sd = num(m.group(2) or m.group(1))
    cols, row = x["top1_cols"].split(), x["top1_row"].split()
    val = None
    if col in cols and row:
        k = len(cols) - cols.index(col)          # align from the right (string cells may contain spaces)
        if k <= len(row):
            val = num(row[-k])
    return val, sd


# the task's pass criteria on rates / scores (higher is better), as (column, bar). Sample-scale counts
# (cp n_pairs, gsp n_groups) are left out: their sample values do not carry over to the full data.
BARS = {"cp": [("abs_pearson", 0.9)], "gsp": [("avg_diff", 47.0)],
        "hr_v2": [("purity", 1.0), ("coverage", 1.0)],
        "td_a": [("explanatory_power", 0.75), ("concentration", 2.2)]}


def gap_to_bar(task, x):
    """Worst relative shortfall of the optimistic top-1 (value + 2 stddev) below the task's bars:
    max over criteria of (bar - (value + 2 sd)) / bar; <= 0: every criterion could pass within the noise.
    Criteria the query does not output are skipped; None if it outputs none (or no stddev was printed)."""
    worst, which = None, None
    for col, bar in BARS.get(task, []):
        v, sd = metric_of(task, x, col)
        if v is None or sd is None:
            continue
        g = (bar - (v + 2 * sd)) / bar
        if worst is None or g > worst:
            worst, which = g, col
    return worst, which


def fd_class(val, sd):
    """fd_hard: violating_groups is an exact count (the answer needs 0), so the question is whether the top-1
    is 0 and stays the same across the 5 samples (stddev 0)."""
    if val is None or sd is None:
        return None
    return f"stddev {'= 0' if sd == 0 else '> 0'}, violations {'= 0' if val == 0 else '> 0'}"


def rel(val, sd):
    if val is None or sd is None:
        return None
    if val == 0:
        return 0.0 if sd == 0 else math.inf
    return sd / abs(val)


def auc(ys, ns):
    ys, ns = [v for v in ys if v is not None], [v for v in ns if v is not None]
    if not ys or not ns:
        return None
    s = sum((a > b) + 0.5 * (a == b) for a in ys for b in ns)
    return s / (len(ys) * len(ns))


def med(v):
    v = [x for x in v if x is not None]
    return statistics.median(v) if v else None


def buggy_batch(task, x, max_groups=4):
    """gsp NULL-bin bug: binary attributes give at most max_groups groups (gsp 4, gsp_b 8, gsp_c 2), so more
    n_groups in the printed result table means a NULL attribute value formed its own bin (agents then re-ran
    the sweep with COALESCE)."""
    if task != "gsp":
        return False
    lines = [ln.split() for ln in x.get("seg", "").splitlines()]
    for k, h in enumerate(lines):
        if "n_groups" in h:
            for row in lines[k + 1:]:
                if not row:
                    break
                try:
                    if int(float(row[-1 - h[::-1].index("n_groups")])) > max_groups:
                        return True
                except (ValueError, IndexError):
                    pass
    return False


def trial_info(trial):
    start, limit = None, None
    for ln in open(os.path.join(trial, "raw_trace.jsonl")):
        r = X.json.loads(ln)
        if start is None and r.get("timestamp"):
            start = _epoch(r["timestamp"])
        p = r.get("payload") or {}
        if p.get("type") == "message" and p.get("role") == "user":
            t = " ".join(c.get("text", "") for c in p.get("content", []))
            m = re.search(r"within (\d+) (minutes?|hours?)", t)
            if m:
                limit = int(m.group(1)) * (3600 if m.group(2).startswith("hour") else 60)
                break
    return start, limit


def collect():
    rows = []
    for raw in sorted(glob.glob(os.path.join(RM, "*", "sf10", "*", "*duckloop*", "raw_trace.jsonl"))):
        trial = os.path.dirname(raw)
        engine, _, task, _ = trial.split(os.sep)[-4:]
        task = X.TASK.get(task, task)
        run = next((m.group(1) for f in os.listdir(trial) if (m := re.search(r"_run(\d+)\.jsonl$", f))), "?")
        ps = X.trial_prompts(trial)
        X.attach_events(trial, ps)
        start, limit = trial_info(trial)
        for x in ps:
            ans = X.final_answer(x)
            if ans not in ("y", "n"):
                continue
            r = {"db": "DuckDB" if engine == "duck" else "PG", "task": task, "run": run, "stage": x["stage"],
                 "answer": ans, "est_s": dur(x["next_est"]),
                 "budget_used": (x["t_prompt"] - start) / limit if start and limit else None}
            el = re.search(r"Elapsed on [^:]+: ([^.]+\.?\d*\s*\w+)\.", x["question"])
            r["elapsed_s"] = dur(el.group(1)) if el else None
            r["est_ratio"] = r["est_s"] / r["elapsed_s"] if r["est_s"] and r["elapsed_s"] else None
            r["value"], r["sd"] = metric_of(task, x)
            r["gap"], r["gap_col"] = gap_to_bar(task, x)
            r["fd_class"] = fd_class(r["value"], r["sd"]) if task == "fd_hard" else None
            r["rel_sd"] = rel(r["value"], r["sd"])
            pg = x.get("progress")
            r["killed"] = pg["killed"] if pg and x["stage"] == LOOP1 else None
            r["eta_s"] = dur(pg["eta"]) if pg and x["stage"] == LOOP1 else None
            r["n_queries"] = pg["total"] if pg and x["stage"] == LOOP1 else None
            r["buggy"] = buggy_batch(task, x)
            rows.append(r)
    return rows


def f(v, d=2):
    if v is None:
        return "–"
    if v == math.inf:
        return "∞"
    if abs(v) >= 1000:
        return f"{v:,.0f}"
    return f"{v:.{d}g}" if abs(v) < 0.01 and v != 0 else f"{v:.{d}f}"


def fs(v):
    return "–" if v is None else (f"{v * 1000:.0f} ms" if v < 1 else f"{v:.1f} s" if v < 120 else f"{v / 60:.1f} min")


def a(v):
    return "–" if v is None else (f"**{v:.2f}**" if abs(v - 0.5) >= 0.2 else f"{v:.2f}")


def main():
    rows = collect()
    tasks = sorted({r["task"] for r in rows})
    with open(os.path.join(RM, "probe_decisions.tsv"), "w") as fo:
        cols = ["db", "task", "run", "stage", "answer", "est_s", "elapsed_s", "est_ratio", "budget_used", "value",
                "sd", "rel_sd", "gap", "gap_col", "fd_class", "killed", "eta_s", "n_queries"]
        fo.write("\t".join(cols) + "\n")
        for r in rows:
            fo.write("\t".join("" if r[c] is None else str(r[c]) for c in cols) + "\n")

    L = ["# Agents' y / n at the [Y/N] prompts vs what the probe printed", "",
         "Prompts of `results_main/probe_answers.md` answered y or n (interrupted / abandoned ones left out). "
         "Generated by `analysis/probe_decisions.py`; per-prompt values in `probe_decisions.tsv`.", "",
         "- **AUC** = P(value at a y prompt > value at an n prompt), ties count ½. 0.5 = no relation; above 0.5 = "
         "larger values go with **y**, below = with **n**. Bold: |AUC − 0.5| ≥ 0.2. Descriptive only: cells are "
         "small and the prompts of one trial come from one agent session.",
         "- **est** = printed estimated time of the next stage; **est ÷ elapsed** = that over the elapsed time "
         "printed for the current stage (execute prompts); **budget used** = time since the trial started ÷ its "
         "time limit (\"within 30 minutes\").",
         "- **metric**: cp `abs_pearson`, fd_hard `violating_groups`, gsp `avg_diff`, hr_v2 `purity`, td_a "
         "`explanatory_power` — only prompts whose query outputs it. **value** = its top-1 value; **rel. sd** = "
         "stddev across the 5 samples ÷ |value| (0 if both 0, ∞ if only the value is 0; per-row ranges: the "
         "range's upper end).", ""]

    L += ["## 1. Escalation prompts: estimated time, budget, stddev", "",
          "### Does the query output the task metric?", "",
          "Most prompts at execute come from exploration queries (schema, distributions, counts) that do not "
          "compute the task metric; the stddev / value columns below only cover the ones that do.", "",
          "| stage | task | outputs the metric (y/n) | does not (y/n) |", "|---|---|---|---|"]
    for st in STAGES:
        for t in tasks + ["all"]:
            rs = [r for r in rows if r["stage"] == st and (t == "all" or r["task"] == t)]
            if rs:
                c = lambda has, ans: sum((r["value"] is not None) == has and r["answer"] == ans for r in rs)  # noqa: E731
                L.append(f"| {st} | {t} | {c(True, 'y')}/{c(True, 'n')} | {c(False, 'y')}/{c(False, 'n')} |")
    L.append("")
    for st in STAGES:
        L += [f"### {st}", "",
              "| task | y/n | est (median y / n) | AUC est | est ÷ elapsed (y / n) | AUC | budget used (y / n) | AUC "
              "| metric prompts (y/n) | value (y / n) | AUC value | rel. sd (y / n) | AUC rel. sd |",
              "|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
        for t in tasks + ["all"]:
            rs = [r for r in rows if r["stage"] == st and (t == "all" or r["task"] == t)]
            if not rs:
                continue
            Y = [r for r in rs if r["answer"] == "y"]
            N = [r for r in rs if r["answer"] == "n"]
            g = lambda S, k: [r[k] for r in S]  # noqa: E731
            my = [r for r in Y if r["value"] is not None]
            mn = [r for r in N if r["value"] is not None]
            same_metric = t != "all"
            L.append(
                f"| {t} | {len(Y)}/{len(N)} | {fs(med(g(Y, 'est_s')))} / {fs(med(g(N, 'est_s')))} "
                f"| {a(auc(g(Y, 'est_s'), g(N, 'est_s')))} "
                f"| {f(med(g(Y, 'est_ratio')), 1)} / {f(med(g(N, 'est_ratio')), 1)} "
                f"| {a(auc(g(Y, 'est_ratio'), g(N, 'est_ratio')))} "
                f"| {f(med(g(Y, 'budget_used')))} / {f(med(g(N, 'budget_used')))} "
                f"| {a(auc(g(Y, 'budget_used'), g(N, 'budget_used')))} "
                f"| {len(my)}/{len(mn)} "
                f"| {(f(med(g(my, 'value')), 3) + ' / ' + f(med(g(mn, 'value')), 3)) if same_metric else '(mixed)'} "
                f"| {a(auc(g(my, 'value'), g(mn, 'value'))) if same_metric else '–'} "
                f"| {f(med(g(my, 'rel_sd')), 2)} / {f(med(g(mn, 'rel_sd')), 2)} "
                f"| {a(auc(g(my, 'rel_sd'), g(mn, 'rel_sd')))} |")
        L.append("")

    L += ["## 2. Loop first batch → rest of the sample pass: killed queries", "",
          "`killed` = first-batch queries (of 8) killed by the per-query time limit; ETA = printed time to finish "
          "the sample pass.", "",
          "| task | y/n | killed = 0 (y/n) | 1–3 (y/n) | 4–8 (y/n) | AUC killed | ETA (median y / n) | AUC ETA "
          "| queries (median y / n) | budget used (y / n) | AUC |", "|---|---|---|---|---|---|---|---|---|---|---|"]
    for t in tasks + ["all"]:
        rs = [r for r in rows if r["stage"] == LOOP1 and (t == "all" or r["task"] == t) and r["killed"] is not None]
        if not rs:
            continue
        Y = [r for r in rs if r["answer"] == "y"]
        N = [r for r in rs if r["answer"] == "n"]
        g = lambda S, k: [r[k] for r in S]  # noqa: E731
        b = lambda lo, hi: f"{sum(lo <= r['killed'] <= hi for r in Y)}/{sum(lo <= r['killed'] <= hi for r in N)}"  # noqa: E731
        L.append(f"| {t} | {len(Y)}/{len(N)} | {b(0, 0)} | {b(1, 3)} | {b(4, 8)} "
                 f"| {a(auc(g(Y, 'killed'), g(N, 'killed')))} | {fs(med(g(Y, 'eta_s')))} / {fs(med(g(N, 'eta_s')))} "
                 f"| {a(auc(g(Y, 'eta_s'), g(N, 'eta_s')))} "
                 f"| {f(med(g(Y, 'n_queries')), 0)} / {f(med(g(N, 'n_queries')), 0)} "
                 f"| {f(med(g(Y, 'budget_used')))} / {f(med(g(N, 'budget_used')))} "
                 f"| {a(auc(g(Y, 'budget_used'), g(N, 'budget_used')))} |")
    nN = [r for r in rows if r["stage"] == LOOP1 and r["answer"] == "n"]
    L += ["", "The n answers at this prompt, one by one:", "",
          "| db | task | run | killed | ETA | queries | budget used |", "|---|---|---|---|---|---|---|"]
    for r in nN:
        L.append(f"| {r['db']} | {r['task']} | {r['run']} | {r['killed']} | {fs(r['eta_s'])} | {r['n_queries']} "
                 f"| {f(r['budget_used'])} |")

    L += gap_tables(rows)
    plots = plot(rows, tasks) + plot_bars(rows) + plot_loop_tier(rows) + plot_loop_tier_scatter(rows, tasks) + plot_gap_scatter(rows, tasks)
    if plots:
        L += ["", "## Scatter plots", "", "Estimated time (log) vs stddev ÷ |top-1 value| of the "
              "task metric (log), all tasks and stages in one plot; y green / n red, marker = task. "
              "Only prompts whose query outputs the task metric. "
              "Bars: one panel per range of stddev ÷ |top-1 value|; per answer, the share of its prompts in each "
              "estimated-time bin (y bars sum to 1, n bars sum to 1; numbers = counts). "
              "Last: loop: sample -> larger only, share of n per estimated-time bin, low noise (< 0.1) vs "
              "high noise or no stddev (labels: n / prompts); then the same prompts as dots "
              "(no-stddev prompts on the top band; dashed lines at stddev 0.1 and 100 s). "
              "Then the same prompts by gap to bar (section 3; fd_hard 0 / 1) instead of stddev.", ""] + [f"![{p}]({p})" for p in plots]
    open(os.path.join(RM, "probe_decisions.md"), "w").write("\n".join(L) + "\n")
    print("\n".join(L))


T_BINS = [(0, 1, "< 1 s"), (1, 10, "1–10 s"), (10, 100, "10–100 s"), (100, 1000, "100–1000 s"),
          (1000, math.inf, "≥ 1000 s")]


def n_table(groups, rs):
    """Rows = (label, predicate); columns = estimated-time bins; cell = % n (n / prompts)."""
    def cell(S):
        n = sum(r["answer"] == "n" for r in S)
        return f"{100 * n / len(S):.0f}% ({n}/{len(S)})" if S else "–"
    L = ["| | " + " | ".join(t[2] for t in T_BINS) + " | all |", "|---" * (len(T_BINS) + 2) + "|"]
    for lab, pred in groups + [("all", lambda r: True)]:
        S = [r for r in rs if pred(r)]
        L.append(f"| {lab} | " + " | ".join(cell([r for r in S if lo <= r["est_s"] < hi]) for lo, hi, _ in T_BINS)
                 + f" | {cell(S)} |")
    return L


def fgap(r):   # fd_hard: 0 if the dependency holds on all 5 samples (0 violations, stddev 0), else 1
    if r["task"] != "fd_hard":
        return r["gap"]
    return None if r["fd_class"] is None else (0.0 if r["fd_class"] == "stddev = 0, violations = 0" else 1.0)


def gap_tables(rows):
    g = lambda lo, hi: (lambda r: r["gap"] is not None and lo < r["gap"] <= hi)  # noqa: E731
    gap_groups = [("gap ≤ 0 (could pass)", lambda r: r["gap"] is not None and r["gap"] <= 0),
                  ("0 – 0.25", g(0, 0.25)), ("0.25 – 0.5", g(0.25, 0.5)), ("> 0.5", g(0.5, math.inf)),
                  ("no metric", lambda r: r["gap"] is None)]
    fd_groups = [(c, (lambda c: lambda r: r["fd_class"] == c)(c)) for c in
                 ("stddev = 0, violations = 0", "stddev = 0, violations > 0", "stddev > 0, violations = 0",
                  "stddev > 0, violations > 0")] + [("no metric", lambda r: r["fd_class"] is None)]
    L = ["", "## 3. Distance to the task's bar (instead of stddev ÷ value)", "",
         "**gap** = worst over the task's criteria of (bar − (top-1 value + 2·stddev)) ÷ bar: how far even an "
         "optimistic top-1 (two stddevs up) stays below the bar; ≤ 0 = every criterion could pass within the "
         "noise. Criteria: cp `abs_pearson` ≥ 0.9; gsp `avg_diff` > 47; hr_v2 `purity` and `coverage` = 1; td_a "
         "`explanatory_power` ≥ 0.75 and `concentration` ≥ 2.2 (sample-scale counts like `n_pairs` / `n_groups` "
         "left out). fd_hard separately: `violating_groups` is an exact count that must be 0, so whether the "
         "top-1 is 0 and whether its stddev across the 5 samples is 0. Cells: % n (n / prompts)."]
    def pct(S):
        n = sum(r["answer"] == "n" for r in S)
        return f"{100 * n / len(S):.0f}% ({n}/{len(S)})" if S else "–"
    lt = [r for r in rows if r["stage"] == "loop: sample -> larger" and r["est_s"]]
    L += ["", "### Summary: loop: sample -> larger, all five tasks", "",
          "fd_hard included with gap = 0 when its top-1 has 0 violating groups with stddev 0 (the dependency holds "
          "on all 5 samples), else 1.", "",
          "| gap to bar | n below 100 s | n at ≥ 100 s |", "|---|---|---|"]
    for lab, pred in (("≤ 0.25", lambda v: v is not None and v <= 0.25),
                      ("0.25 – 0.5", lambda v: v is not None and 0.25 < v <= 0.5),
                      ("> 0.5", lambda v: v is not None and v > 0.5), ("no metric", lambda v: v is None)):
        S = [r for r in lt if pred(fgap(r))]
        L.append(f"| {lab} | {pct([r for r in S if r['est_s'] < 100])} | {pct([r for r in S if r['est_s'] >= 100])} |")
    for title, st in (("loop: sample -> larger", ["loop: sample -> larger"]), ("all escalation prompts", STAGES)):
        rs = [r for r in rows if r["stage"] in st and r["est_s"]]
        L += ["", f"### {title}: cp, gsp, hr_v2, td_a", ""] + n_table(gap_groups, [r for r in rs if r["task"] != "fd_hard"])
        L += ["", f"### {title}: fd_hard", ""] + n_table(fd_groups, [r for r in rs if r["task"] == "fd_hard"])
    return L


def plot(rows, tasks):
    """One plot: every escalation prompt (all three stages) on shared log axes (both are task-independent: seconds, and stddev as a
    fraction of the top-1 value); colour = answer, marker = task. A stddev below 1e-6 of the value (0, or float noise) sits on the bottom line, an
    infinite one (value 0, stddev > 0) on the top line."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from matplotlib.lines import Line2D
    except ImportError:
        return []
    rs = [r for r in rows if r["stage"] in STAGES and r["est_s"] and r["rel_sd"] is not None]
    if not rs:
        return []
    fin = [r["rel_sd"] for r in rs if r["rel_sd"] < math.inf]
    lo, hi = 1e-6, max(fin) * 3          # below 1e-6 (0, or float noise around 0) drawn as 0
    mk = dict(zip(tasks, ["o", "s", "^", "D", "v", "P"]))
    col = {"y": "tab:green", "n": "tab:red"}
    fig, ax = plt.subplots(figsize=(7.5, 5))
    for t in tasks:
        for ans in ("n", "y"):
            P = [r for r in rs if r["task"] == t and r["answer"] == ans]
            if P:
                ax.scatter([r["est_s"] for r in P], [min(max(r["rel_sd"], lo), hi) for r in P],
                           c=col[ans], marker=mk[t], alpha=0.65, s=30, edgecolors="none")
    ny, nn = sum(r["answer"] == "y" for r in rs), sum(r["answer"] == "n" for r in rs)
    ax.set_title(f"All escalation prompts ({ny} y / {nn} n)", fontsize=10)
    ax.axhline(lo, color="0.8", lw=0.8, zorder=0)
    ax.axhline(hi, color="0.8", lw=0.8, zorder=0)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("estimated time of next stage (s)")
    ax.set_ylabel("stddev / |top-1 metric value|\n(bottom line: < 1e-6 incl. 0, top line: ∞)")
    handles = [Line2D([], [], ls="", marker="o", color=col[a], label=a) for a in ("y", "n")] + \
              [Line2D([], [], ls="", marker=mk[t], color="0.3", label=f"{t} ({METRIC[t]})") for t in tasks]
    fig.legend(handles=handles, loc="lower center", ncol=4, fontsize=8, frameon=False)
    fig.tight_layout(rect=(0, 0.1, 1, 1))
    name = "probe_decisions_scatter.png"
    fig.savefig(os.path.join(RM, name), dpi=130)
    plt.close(fig)
    return [name]


def plot_bars(rows):
    """Per range of stddev / |top-1 value| (one panel each): the distribution of the estimated time of the next
    stage over time bins, separately for y and for n answers (each answer's bars sum to 1 in a panel)."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return []
    rs = [r for r in rows if r["stage"] in STAGES and r["est_s"] and r["rel_sd"] is not None]
    sd_bins = [(0, 1e-6, "< 1e-6 (≈ 0)"), (1e-6, 1e-2, "1e-6 – 0.01"), (1e-2, 0.1, "0.01 – 0.1"),
               (0.1, math.inf, "≥ 0.1 (incl. ∞)")]
    t_bins = [(0, 1, "< 1 s"), (1, 10, "1–10 s"), (10, 100, "10–100 s"), (100, 1000, "100–1000 s"),
              (1000, math.inf, "≥ 1000 s")]
    col = {"y": "tab:green", "n": "tab:red"}
    fig, axs = plt.subplots(1, len(sd_bins), figsize=(4.2 * len(sd_bins), 3.8), sharey=True)
    x = range(len(t_bins))
    w = 0.38
    for ax, (lo, hi, lab) in zip(axs, sd_bins):
        S = [r for r in rs if lo <= r["rel_sd"] < hi or (hi == math.inf and r["rel_sd"] == math.inf)]
        for k, ans in enumerate(("y", "n")):
            A = [r for r in S if r["answer"] == ans]
            cnt = [sum(tl <= r["est_s"] < th for r in A) for tl, th, _ in t_bins]
            frac = [c / len(A) if A else 0 for c in cnt]
            bars = ax.bar([i + (k - 0.5) * w for i in x], frac, w, color=col[ans], alpha=0.8,
                          label=f"{ans} ({len(A)})")
            for b, c in zip(bars, cnt):
                if c:
                    ax.text(b.get_x() + b.get_width() / 2, b.get_height() + 0.01, str(c), ha="center",
                            va="bottom", fontsize=7)
        ax.set_title(f"stddev / |top-1| {lab}", fontsize=10)
        ax.set_xticks(list(x))
        ax.set_xticklabels([t[2] for t in t_bins], rotation=30, fontsize=8)
        ax.set_xlabel("estimated time of next stage")
        ax.set_ylim(0, 1)
        ax.legend(fontsize=8, frameon=False)
    axs[0].set_ylabel("fraction of the answer's prompts")
    fig.tight_layout()
    name = "probe_decisions_bars.png"
    fig.savefig(os.path.join(RM, name), dpi=130)
    plt.close(fig)
    return [name]


def plot_loop_tier(rows):
    """loop: sample -> larger only: share of n answers per estimated-time bin, low noise (stddev / |top-1| < 0.1)
    vs high noise or no stddev (query does not output the task metric). Labels: n / prompts in the bin."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return []
    rs = [r for r in rows if r["stage"] == "loop: sample -> larger" and r["est_s"]]
    t_bins = [(0, 1, "< 1 s"), (1, 10, "1–10 s"), (10, 100, "10–100 s"), (100, 1000, "100–1000 s"),
              (1000, math.inf, "≥ 1000 s")]
    low = lambda r: r["rel_sd"] is not None and r["rel_sd"] < 0.1  # noqa: E731
    groups = [("stddev / |top-1| < 0.1", [r for r in rs if low(r)], "tab:blue"),
              ("≥ 0.1 or no stddev", [r for r in rs if not low(r)], "tab:orange")]
    fig, ax = plt.subplots(figsize=(7, 4))
    w = 0.38
    for k, (lab, S, c) in enumerate(groups):
        for i, (tl, th, _) in enumerate(t_bins):
            B = [r for r in S if tl <= r["est_s"] < th]
            if not B:
                continue
            n = sum(r["answer"] == "n" for r in B)
            x = i + (k - 0.5) * w
            ax.bar(x, n / len(B), w, color=c, alpha=0.85, label=lab if i == 0 or not ax.get_legend_handles_labels()[1].count(lab) else None)
            ax.text(x, n / len(B) + 0.015, f"{n}/{len(B)}", ha="center", va="bottom", fontsize=8)
    ax.set_xticks(range(len(t_bins)))
    ax.set_xticklabels([t[2] for t in t_bins])
    ax.set_xlabel("estimated time of the larger-sample run")
    ax.set_ylabel("share of n answers")
    ax.set_ylim(0, 1.1)
    ax.set_title(f"loop: sample -> larger ({len(rs)} prompts)", fontsize=10, pad=24)
    ax.legend(fontsize=8, frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=2)
    fig.tight_layout()
    name = "probe_decisions_loop_tier.png"
    fig.savefig(os.path.join(RM, name), dpi=130)
    plt.close(fig)
    return [name]


def plot_loop_tier_scatter(rows, tasks):
    """loop: sample -> larger only, one dot per prompt: estimated time of the larger-sample run vs stddev /
    |top-1 value|; y green / n red, marker = task. Below 1e-6 (incl. 0) on the bottom line; prompts whose query
    does not output the task metric (no stddev) on the top band. Dashed: stddev 0.1 and 100 s."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from matplotlib.lines import Line2D
    except ImportError:
        return []
    rs = [r for r in rows if r["stage"] == "loop: sample -> larger" and r["est_s"]]
    fin = [r["rel_sd"] for r in rs if r["rel_sd"] is not None and r["rel_sd"] < math.inf]
    lo, top = 1e-6, max(fin) * 3
    nosd = top * 10
    mk = dict(zip(tasks, ["o", "s", "^", "D", "v", "P"]))
    col = {"y": "tab:green", "n": "tab:red"}
    fig, ax = plt.subplots(figsize=(7.5, 5))
    for t in tasks:
        for ans in ("n", "y"):
            P = [r for r in rs if r["task"] == t and r["answer"] == ans]
            if P:
                ys = [nosd if r["rel_sd"] is None else min(max(r["rel_sd"], lo), top) for r in P]
                ax.scatter([r["est_s"] for r in P], ys, c=col[ans], marker=mk[t], alpha=0.65, s=34,
                           edgecolors="none")
    for yv in (lo, nosd):
        ax.axhline(yv, color="0.85", lw=0.8, zorder=0)
    ax.axhline(0.1, color="0.4", lw=0.9, ls="--", zorder=0)
    ax.axvline(100, color="0.4", lw=0.9, ls="--", zorder=0)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ticks = [1e-6, 1e-4, 1e-2, 1, nosd]
    ax.set_yticks(ticks)
    ax.set_yticklabels(["≤ 1e-6 (incl. 0)", "1e-4", "0.01", "1", "no stddev"])
    ax.set_xlabel("estimated time of the larger-sample run (s)")
    ax.set_ylabel("stddev / |top-1 metric value|")
    ny, nn = sum(r["answer"] == "y" for r in rs), sum(r["answer"] == "n" for r in rs)
    ax.set_title(f"loop: sample -> larger ({ny} y / {nn} n)", fontsize=10)
    handles = [Line2D([], [], ls="", marker="o", color=col[a], label=a) for a in ("y", "n")] + \
              [Line2D([], [], ls="", marker=mk[t], color="0.3", label=f"{t} ({METRIC[t]})") for t in tasks]
    fig.legend(handles=handles, loc="lower center", ncol=4, fontsize=8, frameon=False)
    fig.tight_layout(rect=(0, 0.1, 1, 1))
    name = "probe_decisions_loop_tier_scatter.png"
    fig.savefig(os.path.join(RM, name), dpi=130)
    plt.close(fig)
    return [name]


def plot_gap_scatter(rows, tasks):
    """loop: sample -> larger only, one dot per prompt: estimated time of the larger-sample run vs gap to bar
    (fgap: fd_hard 0 / 1); y green / n red, marker = task. Prompts whose query outputs none of the task's
    criteria on the top band. Small vertical jitter on fd_hard and the band (discrete values). Dashed: gap 0.25,
    0.5 and 100 s."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from matplotlib.lines import Line2D
    except ImportError:
        return []
    import random
    rnd = random.Random(0)
    rs = [r for r in rows if r["stage"] == "loop: sample -> larger" and r["est_s"]]
    band = 1.3
    mk = dict(zip(tasks, ["o", "s", "^", "D", "v", "P"]))
    col = {"y": "tab:green", "n": "tab:red"}
    fig, ax = plt.subplots(figsize=(7.5, 5))
    for t in tasks:
        for ans in ("n", "y"):
            P = [r for r in rs if r["task"] == t and r["answer"] == ans]
            if P:
                ys = [band + rnd.uniform(-0.05, 0.05) if fgap(r) is None else
                      fgap(r) + (rnd.uniform(-0.03, 0.03) if t == "fd_hard" else 0) for r in P]
                ax.scatter([r["est_s"] for r in P], ys, c=col[ans], marker=mk[t], alpha=0.65, s=34,
                           edgecolors="none")
    ax.axhline(band, color="0.85", lw=8, zorder=0)
    ax.axhline(0, color="0.7", lw=0.8, zorder=0)
    for yv in (0.25, 0.5):
        ax.axhline(yv, color="0.4", lw=0.9, ls="--", zorder=0)
    ax.axvline(100, color="0.4", lw=0.9, ls="--", zorder=0)
    ax.set_xscale("log")
    ax.set_yticks([-1, -0.5, 0, 0.25, 0.5, 1, band])
    ax.set_yticklabels(["-1", "-0.5", "0", "0.25", "0.5", "1", "no metric"])
    ax.set_ylim(-1.05, band + 0.15)
    ax.set_xlabel("estimated time of the larger-sample run (s)")
    ax.set_ylabel("gap to bar  (≤ 0: could pass within 2 stddev)")
    ny, nn = sum(r["answer"] == "y" for r in rs), sum(r["answer"] == "n" for r in rs)
    ax.set_title(f"loop: sample -> larger ({ny} y / {nn} n)", fontsize=10)
    handles = [Line2D([], [], ls="", marker="o", color=col[a], label=a) for a in ("y", "n")] + \
              [Line2D([], [], ls="", marker=mk[t], color="0.3", label=t + (" (0 / 1)" if t == "fd_hard" else ""))
               for t in tasks]
    fig.legend(handles=handles, loc="lower center", ncol=4, fontsize=8, frameon=False)
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    name = "probe_decisions_gap_scatter.png"
    fig.savefig(os.path.join(RM, name), dpi=130)
    plt.close(fig)
    return [name]


if __name__ == "__main__":
    main()
