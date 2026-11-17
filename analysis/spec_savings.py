#!/usr/bin/env python3
"""Latency saved by speculative computation in the loop trials of results_main/{duck,pg}/sf10.

At every [Y/N] prompt duckloop / pgloop (_speculate.py) runs the next stage in the background as if the
answer were y. Saving = the latency without speculation minus the latency with it, for the same answers
and the same think times. Per answered prompt k (shown at p_k, answered at a_k; segment k = the stage
after prompt k, computed by the worker in [R_{k-1}, R_k], D_k = R_k - R_{k-1}):
  y   without speculation the stage starts at a_k: the agent waits D_k. With it: max(0, R_k - a_k).
      saving_k = D_k - max(0, R_k - a_k)
  n   without speculation nothing runs. With it the reply waits for the worker to stop:
      saving_k = -(spec_end - a_k) (a cost); the worker's work on segment k is wasted compute.
realized (y only): the part of saving_k the agent could see. It saw segment k at v_k (the first tool call
on that process that returned after the segment was ready); without speculation it could see it no
earlier than a_k + D_k, so realized_k = max(0, a_k + D_k - v_k) (<= saving_k).

Boundaries R_k come from duckloop_events.jsonl: R_0 = spec_start; when the agent answered before the
segment was ready (segments_ready = 0), R_k = the time the next prompt was asked (answer.wall - waited_s)
or the chain's end (loop_end / spec_end done) -- exact. When it was ready (segments_ready >= 1), R_k lies
between the last logged event of segment k and the first one of segment k+1 (capped at a_k); execute
chains: the next stage's exec_start follows R_k at once, so R_k = that bound; loop chains: the gap holds
the sample-pass summary + top-1 stddev (segment k) and the larger-sample prefix materialization
(segment k+1), so R_k is estimated from the exactly observed cases (median share of the gap) and the
[lo, hi] range is kept.
Trials without duckloop_events.jsonl are skipped. Writes results_main/spec_savings.tsv / .md.
"""
import collections
import glob
import json
import os
import re
import statistics
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from count_loop_queries import RM, _epoch  # noqa: E402

TASK = {"correlated_pairs": "cp", "fd_hard": "fd_hard", "gender_spending_pattern": "gsp",
        "habitual_returner_discovery_v2": "hr_v2", "trend_diagnosis_a": "td_a"}
STAGE = {"exec_large": "execute: sample -> larger", "exec_full": "execute: larger -> full",
         "loop_rest": "loop: first batch -> rest of sample pass", "loop_tier": "loop: sample -> larger"}


def seg_events(evs, prompt):
    """The worker's logged events of the segment that follows `prompt`."""
    out = []
    for e in evs:
        k, ev = e.get("kind"), e["event"]
        if prompt == "exec_large" and ev in ("exec_start", "exec_end") and k == "large":
            out.append(e)
        elif prompt == "exec_full" and ev in ("exec_start", "exec_end") and k == "full":
            out.append(e)
        elif prompt == "loop_rest" and ev in ("batch_start", "batch_end") and k == "sample" \
                and e.get("batch_index", 0) >= 1:
            out.append(e)
        elif prompt == "loop_tier" and ev in ("batch_start", "batch_end") and k in ("large", "full"):
            out.append(e)
    return out


def chain_rows(evs):
    """Per answered prompt of one chain (one loop_id): timing dicts; R as (lo, hi) or exact."""
    ss = [e for e in evs if e["event"] in ("spec_start", "spec_resume")]
    ans = [e for e in evs if e["event"] == "answer"]
    if not ss or not ans:
        return []
    resumed = any(e["event"] == "spec_resume" for e in evs)
    done = [e["wall"] for e in evs if e["event"] == "spec_end" and e.get("state") == "done"]
    ends = [e["wall"] for e in evs if e["event"] == "spec_end"]
    loop_end = [e["wall"] for e in evs if e["event"] == "loop_end"]
    expired = [e["wall"] for e in evs if e["event"] == "spec_expire"]
    R = [(ss[0]["wall"], ss[0]["wall"], "exact")]       # R_0
    rows = []
    for i, e in enumerate(ans):
        a, ask = e["wall"], e["wall"] - e["waited_s"]
        nxt = ans[i + 1] if i + 1 < len(ans) else None
        row = {"prompt": e["prompt"], "proceed": bool(e["proceed"]), "a": a, "think": e["waited_s"],
               "ahead": e["segments_ready"] >= 1, "worker": e["worker"], "R_prev": R[-1],
               "expired": any(ask <= x <= a for x in expired), "resumed": resumed, "chain_events": evs}
        if not e["proceed"]:
            stop = [x for x in ends if x >= a - 1e-3]
            row["stop_cost"] = max(0.0, (min(stop) if stop else a) - a)
            stopped_at = min([x for x in ends if x >= R[-1][0]] or [a])
            row["wasted"] = max(0.0, stopped_at - R[-1][1])
            rows.append(row)
            break
        # end of the segment after this prompt. A next prompt never answered (process abandoned at it) is
        # still dated by its budget stop: spec_expire fires budget_s after the prompt was asked.
        exp = [x for x in evs if x["event"] == "spec_expire" and x["wall"] > a
               and (nxt is None or x["wall"] < nxt["wall"])]
        nprompt = nxt["prompt"] if nxt is not None else (exp[0]["prompt"] if exp else None)
        ask_next = nxt["wall"] - nxt["waited_s"] if nxt is not None else \
            (exp[0]["wall"] - exp[0]["budget_s"] if exp else None)
        if ask_next is not None:
            if not row["ahead"]:
                Rk = (ask_next,) * 2 + ("exact",)
            else:
                lo_ev = seg_events(evs, e["prompt"])
                lo = max([x["wall"] for x in lo_ev if x["wall"] <= a] + [R[-1][0]])
                hi_ev = [x["wall"] for x in seg_events(evs, nprompt) if x["event"].endswith("_start")]
                hi = min(hi_ev + [a]) if hi_ev else a
                hi = max(hi, lo)
                Rk = (lo, hi, "exec" if e["prompt"].startswith("exec") else "loop")
            row["visible"] = ask_next                             # next prompt shown to the agent
            if nxt is None:
                row["note"] = "next prompt never answered (budget stop); segment dated by spec_expire"
        else:
            fin = (loop_end or done)
            if not fin:
                row["note"] = "chain never finished (no done / loop_end)"
                rows.append(row)
                break
            if not row["ahead"]:
                Rk = (fin[0],) * 2 + ("exact",)
            else:
                t = done[0] if done else fin[0]
                Rk = (t, t, "exact")
            row["visible"] = max(a, fin[0])
        row["R"] = Rk
        R.append(Rk)
        rows.append(row)
    return rows


def trace_calls(trial):
    """Per answer write: (start, session); per session: sorted call-end times."""
    rows = [json.loads(ln) for ln in open(os.path.join(trial, "raw_trace.jsonl"))]
    outs = {}
    for r in rows:
        p = r.get("payload") or {}
        if p.get("type") == "function_call_output":
            outs[p["call_id"]] = (_epoch(r["timestamp"]), p.get("output") or "")
    writes, ends = [], collections.defaultdict(list)
    for r in rows:
        p = r.get("payload") or {}
        if p.get("type") != "function_call" or p.get("name") not in ("exec_command", "write_stdin"):
            continue
        args = json.loads(p.get("arguments") or "{}") if p.get("arguments") else {}
        t_end, out = outs.get(p["call_id"], (None, ""))
        if p["name"] == "exec_command":
            m = re.search(r"session ID (\d+)", out)
            if m and t_end:
                ends[int(m.group(1))].append(t_end)
            continue
        sid = args.get("session_id")
        if t_end:
            ends[sid].append(t_end)
        if re.match(r"\s*[yYnN\x03]", args.get("chars", "")):
            writes.append((_epoch(r["timestamp"]), sid))
    return writes, {k: sorted(v) for k, v in ends.items()}


def main():
    trials = sorted(os.path.dirname(f) for f in glob.glob(os.path.join(RM, "*", "sf10", "*", "*duckloop*", "raw_trace.jsonl")))
    skipped, recs, per_trial = [], [], []
    for trial in trials:
        engine, _, task, name = trial.split(os.sep)[-4:]
        run = next((m.group(1) for f in os.listdir(trial) if (m := re.search(r"_run(\d+)\.jsonl$", f))), "?")
        db, tk = ("DuckDB" if engine == "duck" else "PG"), TASK.get(task, task)
        f = os.path.join(trial, "duckloop_events.jsonl")
        if not os.path.exists(f):
            skipped.append(f"{db} {tk} run{run}")
            continue
        ev = sorted(map(json.loads, open(f)), key=lambda e: e["wall"])
        by = collections.defaultdict(list)
        for e in ev:
            if "loop_id" in e:
                by[e["loop_id"]].append(e)
        writes, ends = trace_calls(trial)
        e2e = None
        tt = os.path.join(trial, "time.txt")
        if os.path.exists(tt):
            m = re.search(r"End-to-End\s*:\s*([\d.]+)s", open(tt).read())
            e2e = float(m.group(1)) if m else None
        rows = [r for lid in by for r in chain_rows(by[lid])]
        for r in rows:
            w = [s for s in writes if s[0] <= r["a"] + 0.5]
            r["session"] = max(w)[1] if w else None
            r.update(db=db, task=tk, run=run, trial=os.path.relpath(trial, RM), ends=ends.get(r["session"], []))
        recs += rows
        per_trial.append({"db": db, "task": tk, "run": run, "e2e": e2e, "rows": rows, "trial": os.path.relpath(trial, RM)})

    # calibrate the loop-chain boundary: exact cases -> share of the [last seg-k event, first seg-k+1 start] gap
    shares = []
    for r in recs:
        if r["proceed"] and r["prompt"] == "loop_rest" and "R" in r and r["R"][2] == "exact":
            evs = r["chain_events"]
            lo = max([x["wall"] for x in seg_events(evs, "loop_rest")] + [r["R_prev"][0]])
            st = [x["wall"] for x in seg_events(evs, "loop_tier") if x["event"] == "batch_start"]
            if st and st[0] > lo and lo <= r["R"][0] <= st[0]:
                shares.append((r["R"][0] - lo) / (st[0] - lo))
    share = statistics.median(shares) if shares else 0.5

    def point(R):
        lo, hi, how = R
        return hi if how == "exec" else (lo + share * (hi - lo) if how == "loop" else lo)

    # second pass: D, savings (point, lo, hi), realized
    for t in per_trial:
        for r in t["rows"]:
            r["saving"] = r["saving_lo"] = r["saving_hi"] = r["realized"] = 0.0
            r["D"] = r["wait"] = None
            if not r["proceed"]:
                r["saving"] = r["saving_lo"] = r["saving_hi"] = -r["stop_cost"]
                continue
            if "R" not in r:
                continue
            Rp, Rk = r["R_prev"], r["R"]
            a = r["a"]
            D = point(Rk) - point(Rp)
            Dlo, Dhi = max(0.0, Rk[0] - Rp[1]), Rk[1] - Rp[0]
            wait = max(0.0, r["visible"] - a)
            r["D"], r["wait"] = D, wait
            r["saving"] = max(0.0, D - wait)
            r["saving_lo"], r["saving_hi"] = max(0.0, Dlo - wait), max(0.0, Dhi - wait)
            seen = [x for x in r["ends"] if x >= r["visible"] - 0.05]
            r["v"] = seen[0] if seen else None
            r["realized"] = min(r["saving"], max(0.0, a + D - r["v"])) if seen else 0.0

    write(per_trial, recs, skipped, share, len(shares))


def f(x, d=1):
    return "–" if x is None else f"{x:,.{d}f}"


def write(per_trial, recs, skipped, share, n_cal):
    cols = ["db", "task", "run", "prompt", "proceed", "think_s", "ready_at_answer", "D_s", "wait_with_spec_s",
            "saving_s", "saving_lo_s", "saving_hi_s", "realized_s", "stop_cost_s", "wasted_s", "boundary", "note", "trial"]
    with open(os.path.join(RM, "spec_savings.tsv"), "w") as fo:
        fo.write("\t".join(cols) + "\n")
        for r in recs:
            fo.write("\t".join(str(x) for x in [
                r["db"], r["task"], r["run"], r["prompt"], "y" if r["proceed"] else "n", f"{r['think']:.3f}",
                "y" if r["ahead"] else "n", "" if r.get("D") is None else f"{r['D']:.3f}",
                "" if r.get("wait") is None else f"{r['wait']:.3f}", f"{r['saving']:.3f}", f"{r['saving_lo']:.3f}",
                f"{r['saving_hi']:.3f}", f"{r['realized']:.3f}", f"{r.get('stop_cost', 0):.3f}",
                f"{r.get('wasted', 0):.3f}", r["R"][2] if "R" in r else "", r.get("note", ""), r["trial"]]) + "\n")

    L = ["# Latency saved by speculative computation (loop trials, sf10)", "",
         "At each [Y/N] prompt duckloop / pgloop starts the next stage in the background as if the answer were y. "
         "**Saving** = latency without speculation − latency with it, same answers and think times. "
         "Generated by `analysis/spec_savings.py` from `duckloop_events.jsonl` (+ `raw_trace.jsonl` for *realized*, "
         "`time.txt` for End-to-End).", "",
         "- **y at prompt k**: saving = D_k − max(0, R_k − a_k): the stage's compute D_k minus what the agent still "
         "waited after answering (R_k = stage ready, a_k = answer). Equals the part of the stage that ran during "
         "the agent's think time.",
         "- **n**: saving = −(time the reply waited for the worker to stop); the speculative work is *wasted* "
         "compute (not latency).",
         "- **realized**: the part of the saving the agent could observe: max(0, a_k + D_k − v_k), v_k = when its "
         "tool call on that process first returned after the stage was ready (≤ saving).",
         "- **E2E w/o spec** = End-to-End + net saving; **share** = net saving / E2E w/o spec.",
         f"- Stage boundary when the stage was ready before the answer: execute chains exact (next stage starts at "
         f"once); loop chains between the last sample batch and the larger-sample run, placed at {share:.0%} of that "
         f"gap (median of {n_cal} exactly observed cases); **range** = saving with the boundary at either end.", ""]
    if skipped:
        L += [f"Skipped (no `duckloop_events.jsonl`): {', '.join(skipped)}.", ""]

    L += ["## Per trial", "",
          "| db | task | run | E2E | prompts (y/n) | saving | range | realized | stop cost (n) | net saving | "
          "E2E w/o spec | share | wasted compute |", "|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    tot = collections.defaultdict(lambda: collections.Counter())
    for t in sorted(per_trial, key=lambda t: (t["db"], t["task"], int(t["run"]) if t["run"].isdigit() else 0)):
        rs = t["rows"]
        y = [r for r in rs if r["proceed"]]
        n = [r for r in rs if not r["proceed"]]
        sv, lo, hi = (sum(r[k] for r in y) for k in ("saving", "saving_lo", "saving_hi"))
        rz = sum(r["realized"] for r in y)
        sc = sum(r["stop_cost"] for r in n)
        ws = sum(r["wasted"] for r in n)
        net = sv - sc
        e2e = t["e2e"]
        wo = e2e + net if e2e is not None else None
        L.append(f"| {t['db']} | {t['task']} | {t['run']} | {f(e2e)}s | {len(y)}/{len(n)} | {f(sv)}s | {f(lo)}–{f(hi)}s "
                 f"| {f(rz)}s | {f(sc, 2)}s | **{f(net)}s** | {f(wo)}s | {f(100 * net / wo if wo else None)}% | {f(ws)}s |")
        for key in ((t["db"],), ("all",)):
            c = tot[key]
            c["trials"] += 1
            c["y"] += len(y)
            c["n"] += len(n)
            for k, v in (("sv", sv), ("lo", lo), ("hi", hi), ("rz", rz), ("sc", sc), ("ws", ws), ("e2e", e2e or 0),
                         ("wo", wo or 0)):
                c[k] += v
    L += ["", "## Totals", "", "| db | trials | y/n | Σ saving | range | Σ realized | Σ stop cost | Σ net | Σ E2E | "
          "Σ E2E w/o spec | share | Σ wasted |", "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for key in sorted(tot, key=lambda k: (k == ("all",), k)):
        c = tot[key]
        net = c["sv"] - c["sc"]
        L.append(f"| {key[0]} | {c['trials']} | {c['y']}/{c['n']} | {f(c['sv'])}s | {f(c['lo'])}–{f(c['hi'])}s | "
                 f"{f(c['rz'])}s | {f(c['sc'], 1)}s | **{f(net)}s** | {f(c['e2e'])}s | {f(c['wo'])}s | "
                 f"**{f(100 * net / c['wo'] if c['wo'] else None)}%** | {f(c['ws'])}s |")

    L += ["", "## By prompt kind", "", "| prompt | answered | y | stage hidden fully (y) | partly (y) | Σ D (y) | "
          "Σ saving (y) | Σ realized | Σ stop cost (n) | Σ wasted (n) |", "|---|---|---|---|---|---|---|---|---|---|"]
    for p in STAGE:
        rs = [r for r in recs if r["prompt"] == p]
        y = [r for r in rs if r["proceed"] and r.get("D") is not None]
        full = sum(1 for r in y if r["wait"] <= 0.05)
        L.append(f"| {STAGE[p]} | {len(rs)} | {len(y)} | {full} | {len(y) - full} | {f(sum(r['D'] for r in y))}s | "
                 f"{f(sum(r['saving'] for r in y))}s | {f(sum(r['realized'] for r in y))}s | "
                 f"{f(sum(r.get('stop_cost', 0) for r in rs if not r['proceed']), 1)}s | "
                 f"{f(sum(r.get('wasted', 0) for r in rs if not r['proceed']))}s |")
    notes = [r for r in recs if (r.get("note") and "never finished" in r["note"]) or r["resumed"]]
    n_exp = sum(1 for r in recs if "budget stop" in r.get("note", ""))
    L += ["", "## Notes", "",
          f"- {n_exp} y answers were followed by a prompt the agent never answered (process abandoned; the "
          f"speculative worker stopped at the 60-s budget): that prompt's show time = spec_expire − 60 s.",
          "- Stop cost: an n during the larger-sample prefix materialization waits for it to stop (up to ~15 s "
          "in DuckDB td_a)."]
    if notes:
        L += [f"- {r['db']} {r['task']} run{r['run']} {r['prompt']}: "
                                      f"{r.get('note') or 'chain resumed after a budget stop'}" for r in notes]
    open(os.path.join(RM, "spec_savings.md"), "w").write("\n".join(L) + "\n")
    print("\n".join(L))


if __name__ == "__main__":
    main()
