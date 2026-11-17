"""Build pairs.json and the three accuracy figures from an extracted_times file.

Tag-aware so a re-run's artifacts are stored SEPARATELY from the originals:
    python make_figures.py            # extracted_times.json -> pairs.json + *.png
    python make_figures.py --tag v2   # extracted_times_v2.json -> pairs_v2.json + *_v2.png

Produces (with the tag suffix): pairs.json, accuracy_scatter.png, roc_auc.png,
error_by_regime.png. The interactive accuracy_viz.html is built separately by
build_viz.py (pass it the pairs file).
"""
from __future__ import annotations

import argparse
import json
import math
import statistics as st
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt          # noqa: E402
from matplotlib.ticker import FixedLocator, FixedFormatter  # noqa: E402
from matplotlib.lines import Line2D      # noqa: E402
import numpy as np                       # noqa: E402

HERE = Path(__file__).resolve().parent
FLOOR = 1e-3
UNDER = "#2a78d6"
OVER = "#e34948"
MID = "#c8ccd2"


def build_pairs(times_path):
    r = json.load(open(times_path))
    pairs = []

    def add(rec, kind, est, act, es, as_):
        pairs.append({"task": rec["task"], "trial": rec["trial"][-6:],
                      "card": rec["card"], "call": rec.get("call", 0),
                      "pass_kind": kind, "est": est, "act": act,
                      "est_spill": es, "act_spill": as_})
    for x in r:
        k = x.get("kind")
        if k == "loop":
            add(x, "loop_query_p2", x.get("e2_loop"), x.get("a2_loop"), x.get("e2_spill"), x.get("a2_spill"))
            add(x, "loop_mat_p3", x.get("e3_mat"), x.get("a3_mat"), x.get("e3_mat_spill"), x.get("a3_spill"))
            add(x, "loop_query_p3", x.get("e3_loop"), x.get("a3_loop"), x.get("e3_loop_spill"), x.get("a3_spill"))
        elif k == "execute":
            add(x, "exec_larger", x.get("e2_time"), x.get("a2_time"), x.get("e2_spill"), x.get("a2_spill"))
            add(x, "exec_full", x.get("e3_time"), x.get("a3_time"), x.get("e3_spill"), x.get("a3_spill"))
    return pairs


def _hx(h):
    h = h.lstrip("#")
    return tuple(int(h[i:i + 2], 16) for i in (0, 2, 4))


def _mix(a, b, t):
    A, B = _hx(a), _hx(b)
    return tuple((A[i] + (B[i] - A[i]) * t) / 255 for i in range(3))


def _divcol(e, a):
    lr = math.log10(max(e, FLOOR) / max(a, FLOOR))
    t = max(-1, min(1, lr))
    return _mix(MID, OVER if t >= 0 else UNDER, abs(t))


def scatter(tp, out):
    xs = [max(p["act"], FLOOR) for p in tp]
    ys = [max(p["est"], FLOOR) for p in tp]
    cols = [_divcol(p["est"], p["act"]) for p in tp]
    spill = [p for p in tp if p.get("est_spill")]
    sx = [max(p["act"], FLOOR) for p in spill]
    sy = [max(p["est"], FLOOR) for p in spill]
    lo, xhi = 1e-3, 600.0
    yhi = 10 ** math.ceil(math.log10(max(ys)))
    minors = [0.002, 0.005, 0.02, 0.05, 0.2, 0.5, 2, 5, 20, 30, 120, 180, 300,
              1200, 1800, 2400, 7200, 21600, 172800]
    plt.rcParams.update({"font.size": 13, "axes.labelsize": 14, "axes.titlesize": 15,
                         "xtick.labelsize": 11, "ytick.labelsize": 11, "legend.fontsize": 11,
                         "figure.dpi": 300, "savefig.dpi": 300, "axes.linewidth": 0.9})
    fig, ax = plt.subplots(figsize=(3.6, 3.55))
    ax.plot([lo, xhi], [lo, xhi], color="#444", lw=1.5, zorder=1)
    ax.scatter(xs, ys, s=9, c=cols, linewidths=0, alpha=0.85, zorder=3)
    ax.scatter(sx, sy, s=70, facecolors="none", edgecolors="#111", linewidths=1.4, zorder=5)
    ax.set_xscale("log"); ax.set_yscale("log"); ax.set_xlim(lo, xhi); ax.set_ylim(lo, yhi)
    xt = [(1e-3, "1ms"), (1, "1s"), (10, "10s"), (60, "1min"), (600, "10min")]
    yt = [(1e-3, "1ms"), (1, "1s"), (10, "10s"), (60, "1min"), (600, "10min"), (3600, "1h"), (86400, "1d")]
    ax.xaxis.set_major_locator(FixedLocator([t for t, _ in xt])); ax.xaxis.set_major_formatter(FixedFormatter([l for _, l in xt]))
    ax.yaxis.set_major_locator(FixedLocator([t for t, _ in yt if t <= yhi])); ax.yaxis.set_major_formatter(FixedFormatter([l for t, l in yt if t <= yhi]))
    ax.xaxis.set_minor_locator(FixedLocator([m for m in minors if lo <= m <= xhi])); ax.xaxis.set_minor_formatter(FixedFormatter([]))
    ax.yaxis.set_minor_locator(FixedLocator([m for m in minors if lo <= m <= yhi])); ax.yaxis.set_minor_formatter(FixedFormatter([]))
    for t in ax.get_xticklabels():
        t.set_rotation(35); t.set_ha("right"); t.set_rotation_mode("anchor")
    ax.set_xlabel("actual time"); ax.set_ylabel("estimated time")
    ax.grid(True, which="major", color="#dce1e8", lw=0.8, zorder=0)
    ax.grid(True, which="minor", color="#eef1f5", lw=0.6, zorder=0)
    ax.tick_params(which="minor", length=2, color="#c8ccd2")
    leg = [Line2D([0], [0], color="#444", lw=1.5, label="exact"),
           Line2D([0], [0], marker="o", color="w", markerfacecolor=OVER, markersize=7, label="over-est."),
           Line2D([0], [0], marker="o", color="w", markerfacecolor=UNDER, markersize=7, label="under-est."),
           Line2D([0], [0], marker="o", color="w", markerfacecolor="none", markeredgecolor="#111", markeredgewidth=1.4, markersize=9, label="est. disk spill")]
    ax.legend(handles=leg, loc="upper left", framealpha=0.92, handlelength=1.3, borderpad=0.5, labelspacing=0.4)
    fig.tight_layout(pad=0.4); fig.savefig(out, bbox_inches="tight"); plt.close(fig)
    return len(tp), len(spill)


def roc(tp, out, thresholds=(10, 30, 60)):
    est = [p["est"] for p in tp]; act = [p["act"] for p in tp]

    def roc_auc(scores, labels):
        order = sorted(range(len(scores)), key=lambda i: -scores[i])
        P = sum(labels); N = len(labels) - P
        xs = [0.0]; ys = [0.0]; tpc = fpc = 0; prev = None
        for i in order:
            if prev is not None and scores[i] != prev:
                xs.append(fpc / N); ys.append(tpc / P)
            if labels[i] == 1:
                tpc += 1
            else:
                fpc += 1
            prev = scores[i]
        xs.append(fpc / N); ys.append(tpc / P)
        auc = sum((xs[k] - xs[k - 1]) * (ys[k] + ys[k - 1]) / 2 for k in range(1, len(xs)))
        return xs, ys, auc
    plt.rcParams.update({"font.size": 13, "axes.labelsize": 14, "axes.titlesize": 15,
                         "xtick.labelsize": 12, "ytick.labelsize": 12, "legend.fontsize": 10.5,
                         "figure.dpi": 300, "savefig.dpi": 300, "axes.linewidth": 0.9})
    fig, ax = plt.subplots(figsize=(3.6, 3.55))
    palette = ["#2a78d6", "#eb6834", "#1baf7a"]
    aucs = {}
    for k, B in enumerate(thresholds):
        labels = [1 if a > B else 0 for a in act]
        if not 0 < sum(labels) < len(labels):   # need both fast and slow passes
            continue
        cols = {B: palette[k % len(palette)]}
        xs, ys, auc = roc_auc(est, labels); aucs[B] = auc
        ax.plot(xs, ys, color=cols[B], lw=2, label=f"B={B}s  (AUC {auc:.3f})")
    ax.plot([0, 1], [0, 1], color="#8a949e", lw=1.2, ls=(0, (4, 3)), label="chance")
    ax.set_xlim(0, 1); ax.set_ylim(0, 1); ax.set_aspect("equal")
    ax.set_xlabel("false-positive rate\n(fast query called slow)")
    ax.set_ylabel("true-positive rate\n(slow query called slow)")
    ax.set_title("fast/slow ROC")
    ax.grid(True, color="#e3e8ee", lw=0.8, zorder=0)
    ax.legend(loc="lower right", framealpha=0.92, handlelength=1.6, borderpad=0.4, labelspacing=0.4)
    fig.tight_layout(pad=0.4); fig.savefig(out, bbox_inches="tight"); plt.close(fig)
    return aucs


def error_by_regime(tp, out):
    bins = [("<0.1s", 0, 0.1), ("0.1-1s", 0.1, 1), ("1-10s", 1, 10),
            ("10-60s", 10, 60), (">=60s", 60, 1e18)]
    FLOORY = 1e-4

    def col(p):
        return OVER if p["est"] >= p["act"] else UNDER
    data, cols, ns = [], [], []
    for name, lo, hi in bins:
        g = [p for p in tp if lo <= p["act"] < hi]
        data.append([max(abs(p["est"] - p["act"]), FLOORY) for p in g])
        cols.append([col(p) for p in g]); ns.append(len(g))
    plt.rcParams.update({"font.size": 12, "axes.labelsize": 13, "axes.titlesize": 14,
                         "xtick.labelsize": 11.5, "ytick.labelsize": 11, "legend.fontsize": 10,
                         "figure.dpi": 300, "savefig.dpi": 300, "axes.linewidth": 0.9})
    fig, ax = plt.subplots(figsize=(4.5, 3.6)); ax.set_yscale("log")
    pos = np.arange(len(bins))
    ax.boxplot(data, positions=pos, widths=0.55, whis=(10, 90), showfliers=False,
               patch_artist=True, zorder=2,
               medianprops=dict(color="#111", lw=1.8),
               whiskerprops=dict(color="#8a949e", lw=1.1),
               capprops=dict(color="#8a949e", lw=1.1),
               boxprops=dict(facecolor="#f0f3f7", edgecolor="#9aa4af", lw=1.0))
    rng = np.random.default_rng(0)
    for i, (d, c) in enumerate(zip(data, cols)):
        if not d:
            continue
        x = i + rng.uniform(-0.16, 0.16, size=len(d))
        ax.scatter(x, d, s=11, c=c, linewidths=0, alpha=0.8, zorder=4)
    top = 10 ** math.ceil(math.log10(max(max(d) for d in data if d)))
    for i, n in enumerate(ns):
        ax.text(i, top * 1.4, f"n={n}", ha="center", va="bottom", fontsize=9.5, color="#55606c")
    ax.set_xticks(pos); ax.set_xticklabels([b[0] for b in bins])
    ax.set_xlim(-0.6, len(bins) - 0.4); ax.set_ylim(FLOORY, top * 3)
    yt = [(1e-3, "1ms"), (1, "1s"), (60, "1min"), (3600, "1h"), (86400, "1d")]
    ax.set_yticks([t for t, _ in yt]); ax.set_yticklabels([l for _, l in yt])
    ax.set_xlabel("actual time"); ax.set_ylabel("|estimated - actual|")
    ax.set_title("estimation error by query size")
    ax.grid(True, axis="y", which="major", color="#dce1e8", lw=0.8, zorder=0)
    ax.set_axisbelow(True)
    leg = [Line2D([0], [0], marker="o", color="w", markerfacecolor=OVER, markersize=7, label="over-est."),
           Line2D([0], [0], marker="o", color="w", markerfacecolor=UNDER, markersize=7, label="under-est."),
           Line2D([0], [0], color="#111", lw=1.8, label="median"),
           Line2D([0], [0], color="#8a949e", lw=1.1, label="box: IQR / whisker: p10-p90")]
    ax.legend(handles=leg, loc="lower right", framealpha=0.93, handlelength=1.4,
              borderpad=0.5, labelspacing=0.35, fontsize=8.6)
    fig.tight_layout(pad=0.4); fig.savefig(out, bbox_inches="tight"); plt.close(fig)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="")
    tag = ap.parse_args().tag
    sfx = f"_{tag}" if tag else ""
    times = HERE / (f"extracted_times{sfx}.json")
    pairs = build_pairs(times)
    pairs_path = HERE / f"pairs{sfx}.json"
    json.dump(pairs, open(pairs_path, "w"), indent=1)
    tp = [p for p in pairs if p["est"] is not None and p["act"] is not None and not p["act_spill"]]
    n, nsp = scatter(tp, HERE / f"accuracy_scatter{sfx}.png")
    aucs = roc(tp, HERE / f"roc_auc{sfx}.png")
    error_by_regime(tp, HERE / f"error_by_regime{sfx}.png")
    print(f"tag={tag or '(none)'} | total pairs {len(pairs)} | plotted {n} | est_spill {nsp}")
    print(f"  pairs -> {pairs_path.name}")
    print(f"  ROC-AUC: " + ", ".join(f"B={b}s {a:.3f}" for b, a in aucs.items()))


if __name__ == "__main__":
    main()
