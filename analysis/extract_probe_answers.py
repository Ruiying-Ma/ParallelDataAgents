#!/usr/bin/env python3
"""Every [Y/N] prompt duckloop / pgloop showed in the loop trials of results_main/{duck,pg}/sf10, with the
agent's answer and what the probe printed right before it (vanilla trials never get a prompt).

Per prompt:
  stage      execute: sample -> larger | execute: larger -> full | loop: first batch -> rest of sample pass |
             loop: sample -> larger
  answer     y / n from the agent's write_stdin to that process; 'n (EOF)' when the wrapper read no input
             (treated as N); 'y (piped)' / 'n (piped)' when the answer was piped in up front; 'none' when the
             process was abandoned / killed at the prompt
  top1       the first row of the result table shown above the prompt (with its column header)
  stddev     the 'standard deviation across 5 small / larger samples' line (only for numeric results)
  next_est   the estimated time of the next stage, as printed
Cross-check: per trial, the y / n counts against duckloop_events.jsonl 'answer' events (proceed true / false).
Writes results_main/probe_answers.tsv and results_main/probe_answers.md.
"""
import csv
import glob
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from count_loop_queries import RM, _epoch  # noqa: E402

PROMPT = re.compile(r"([^\n]*)\[Y/N\]:")
HDR = re.compile(r"^(Estimated (?:query )?results[^\n]*?):?[ \t]*$", re.M)
SD = re.compile(r"^For (?:this|the top-1) query, the standard deviation across (\d+) (small|larger) samples? is:? ?([^\n]*)", re.M)
TASK = {"correlated_pairs": "cp", "fd_hard": "fd_hard", "gender_spending_pattern": "gsp",
        "habitual_returner_discovery_v2": "hr_v2", "trend_diagnosis_a": "td_a"}


def stage_of(q):
    if "rest of the estimation pass" in q:
        return "loop: first batch -> rest of sample pass"
    if "Proceed to a larger sample" in q:
        return "loop: sample -> larger"
    if "on the full data" in q:
        return "execute: larger -> full"
    return "execute: sample -> larger"


def next_est(q):
    m = (re.search(r"Estimated time on [^:]+: (.+?)\.\s*Proceed", q)
         or re.search(r"is estimated at (~?[\d.,]+ \w+(?: \((?!see the ETA)[^()]*(?:\([^()]*\))?[^()]*\))?)", q))
    return m.group(1).strip() if m else ""


PROG = re.compile(r"^\s*(\d+)/(\d+)\s+(\S+ \w+)\s+(\S+ \w+)\s+(\S+ \w+)\s+(\d+)\s*$", re.M)


def progress(seg):
    """The last row of the loop progress table above a prompt: done, total, elapsed, avg/q, ETA, killed."""
    m = list(PROG.finditer(seg))
    if not m:
        return None
    g = m[-1].groups()
    return {"done": int(g[0]), "total": int(g[1]), "elapsed": g[2], "avg": g[3], "eta": g[4], "killed": int(g[5])}


def top1(seg):
    hs = list(HDR.finditer(seg))
    if not hs:
        return "", "", ""
    h = hs[-1]
    lines = [ln for ln in seg[h.end():].split("\n") if ln.strip()]
    if len(lines) < 2:
        return h.group(1), "", ""
    return h.group(1), " ".join(lines[0].split()), " ".join(lines[1].split())


def trial_prompts(trial):
    rows = [json.loads(ln) for ln in open(os.path.join(trial, "raw_trace.jsonl"))]
    outs = {}
    for r in rows:
        p = r.get("payload") or {}
        if p.get("type") == "function_call_output":
            outs[p["call_id"]] = (_epoch(r["timestamp"]), p.get("output") or "")
    procs, live, ordinal = [], {}, 0
    for r in rows:
        p = r.get("payload") or {}
        if p.get("type") != "function_call" or p.get("name") not in ("exec_command", "write_stdin"):
            continue
        ordinal += 1
        try:
            args = json.loads(p.get("arguments") or "{}")
        except json.JSONDecodeError:
            args = {}
        ts, raw = outs.get(p["call_id"], (_epoch(r["timestamp"]), ""))
        raw = raw.replace("\r\n", "\n").replace("\r", "\n")
        body = raw.split("\nOutput:\n", 1)[1] if "\nOutput:\n" in raw else ""
        if p["name"] == "exec_command":
            pr = {"ordinal": ordinal, "cmd": args.get("cmd", ""), "text": "", "prompts": [], "next": 0, "queue": []}
            procs.append(pr)
        else:
            pr = live.get(args.get("session_id"))
            if pr is None:
                continue
            chars = args.get("chars", "")
            for tok in re.findall(r"[^\n]+|\n", chars):   # each answer line goes to the oldest open prompt
                a = tok.strip().lower()
                if tok == "\n" or not a:
                    continue
                if "\x03" in tok:
                    a = "n (Ctrl-C)"
                elif a[0] in "yn":
                    a = a[0]
                pr["queue"].append(a)   # stdin is buffered: an answer typed before the prompt shows is read by it
            while pr["queue"] and pr["next"] < len(pr["prompts"]):
                pr["prompts"][pr["next"]]["answer"] = pr["queue"].pop(0)
                pr["next"] += 1
        start = len(pr["text"])
        pr["text"] += body
        for m in PROMPT.finditer(pr["text"], max(0, start - 400)):
            if any(x["end"] == m.end() for x in pr["prompts"]):
                continue
            prev_end = pr["prompts"][-1]["end"] if pr["prompts"] else 0
            seg = pr["text"][prev_end:m.start()]
            q = pr["text"][max(prev_end, m.start() - 600):m.end()]
            q = q[q.rfind("\n\n") + 2:] if "\n\n" in q else q
            hdr, cols, row = top1(seg)
            sd = list(SD.finditer(seg))
            pr["prompts"].append({"end": m.end(), "t_prompt": ts, "stage": stage_of(q), "next_est": next_est(q),
                                  "question": " ".join(q.split())[-300:], "top1_from": hdr, "top1_cols": cols,
                                  "top1_row": row, "stddev": (sd[-1].group(3).strip() if sd else ""),
                                  "answer": None, "process": pr["ordinal"],
                                  "progress": progress(seg), "seg": seg})
        while pr["queue"] and pr["next"] < len(pr["prompts"]):
            pr["prompts"][pr["next"]]["answer"] = pr["queue"].pop(0) + " (typed ahead)"
            pr["next"] += 1
        m = re.search(r"Process running with session ID (\d+)", raw)
        if m:
            live[int(m.group(1))] = pr
    out = []
    for pr in procs:
        piped = re.search(r"(?:printf|echo|yes)[^|]*\|\s*(?:\S*python|timeout)", pr["cmd"])
        for k, x in enumerate(pr["prompts"]):
            after = pr["text"][x["end"]:pr["prompts"][k + 1]["end"] if k + 1 < len(pr["prompts"]) else None]
            if x["answer"] is None:
                if "no input available" in after[:300]:
                    x["answer"] = "n (EOF)"
                elif piped:
                    x["answer"] = ("n" if re.match(r"\s*(?:\n|$)?\s*Not proceeding", after) else "y") + " (piped)"
                else:
                    x["answer"] = "none"
            out.append(x)
    return out


KIND = {"execute: sample -> larger": "exec_large", "execute: larger -> full": "exec_full",
        "loop: first batch -> rest of sample pass": "loop_rest", "loop: sample -> larger": "loop_tier"}


def attach_events(trial, ps):
    """Match the wrapper's own 'answer' events (one per prompt it asked: kind + proceed) to the prompts, in
    time, by kind; answer_logged = y / n from the event, '' when the trial has no event log or the prompt
    got no answer event (process killed at the prompt)."""
    f = os.path.join(trial, "duckloop_events.jsonl")
    for x in ps:
        x["answer_logged"] = ""
    if not os.path.exists(f):
        return False
    ev = sorted((e for e in map(json.loads, open(f)) if e.get("event") == "answer"), key=lambda e: e["wall"])
    for e in ev:   # an answer belongs to the latest prompt of its kind shown before it (5 s slack: typed ahead)
        cand = [x for x in ps if not x["answer_logged"] and KIND[x["stage"]] == e.get("prompt")
                and x["t_prompt"] <= e["wall"] + 5]
        if cand:
            max(cand, key=lambda x: x["t_prompt"])["answer_logged"] = "y" if e.get("proceed") else "n"
    return True


def final_answer(x):
    """The wrapper's logged answer when there is one, else the one read from the trace."""
    if x["answer_logged"]:
        return x["answer_logged"]
    if "Ctrl-C" in x["answer"]:
        return "interrupted (Ctrl-C)"
    if x["answer"] == "none":
        return "none (abandoned)"
    return x["answer"][:1]


def event_answers(trial):
    f = os.path.join(trial, "duckloop_events.jsonl")
    if not os.path.exists(f):
        return None
    ys = ns = 0
    for ln in open(f):
        e = json.loads(ln)
        if e.get("event") == "answer":
            ys += bool(e.get("proceed"))
            ns += not e.get("proceed")
    return ys, ns


def main():
    rows, checks = [], []
    for raw in sorted(glob.glob(os.path.join(RM, "*", "sf10", "*", "*duckloop*", "raw_trace.jsonl"))):
        trial = os.path.dirname(raw)
        engine, _, task, name = trial.split(os.sep)[-4:]
        run = next((m.group(1) for f in os.listdir(trial) if (m := re.search(r"_run(\d+)\.jsonl$", f))), "?")
        ps = trial_prompts(trial)
        attach_events(trial, ps)
        for i, x in enumerate(ps, 1):
            rows.append({"db": "DuckDB" if engine == "duck" else "PG", "task": TASK.get(task, task), "run": run,
                         "prompt": i, "process": x["process"], "stage": x["stage"], "answer": final_answer(x),
                         "answer_logged": x["answer_logged"] or "–", "answer_in_trace": x["answer"],
                         "top1_from": x["top1_from"], "top1_cols": x["top1_cols"], "top1_row": x["top1_row"],
                         "stddev": x["stddev"], "next_est": x["next_est"], "trial": os.path.relpath(trial, RM),
                         "question": x["question"]})
        ev = event_answers(trial)
        tr = (sum(x["answer"].startswith("y") for x in ps), sum(x["answer"].startswith("n") and x["answer"] != "none" for x in ps))
        checks.append((engine, TASK.get(task, task), run, len(ps), tr, ev))
    keys = list(rows[0])
    with open(os.path.join(RM, "probe_answers.tsv"), "w", newline="") as f:
        w = csv.DictWriter(f, keys, delimiter="\t")
        w.writeheader()
        w.writerows(rows)
    write_md(rows)
    return rows, checks


def cut(v, n):
    v = v.replace("|", "\\|")
    return v if len(v) <= n else v[:n - 1] + "…"


def write_md(rows):
    import collections
    trials = collections.OrderedDict()
    for r in rows:
        trials.setdefault((r["db"], r["task"], r["run"], r["trial"]), []).append(r)
    both = [r for r in rows if r["answer_logged"] != "–" and r["answer_in_trace"] != "none"]
    agree = sum(r["answer_in_trace"].split()[0] == r["answer_logged"] for r in both)
    logged = len(both)
    L = ["# Probe answers in the loop trials", "",
         "Every `[Y/N]` prompt duckloop / pgloop showed in the 32 loop trials of `results_main/{duck,pg}/sf10` "
         "(vanilla trials never get one), with the agent's answer and what the probe printed right before it. "
         "Generated by `analysis/extract_probe_answers.py`; all fields untruncated in `probe_answers.tsv`.", "",
         "- **stage**: `execute` = con.execute (sample → larger sample → full data); `loop` = con.loop "
         "(first batch → rest of the sample pass; sample → larger sample).",
         "- **answer**: the y / n the wrapper logged (`duckloop_events.jsonl`, matched to the prompt); for the 6 "
         "trials without an event log, the y / n the agent typed (trace). *interrupted* = the agent pressed Ctrl-C "
         f"at the prompt; *none* = process abandoned at the prompt. Where both the log and the trace have an answer, they agree on {agree} / {logged} prompts.",
         "- **top-1**: first row of the result table above the prompt (`columns → row`). **stddev**: the 'standard "
         "deviation across 5 small / larger samples' line (shown only for numeric results; never at the loop's "
         "first-batch prompt). **next-stage est.**: the printed estimate for the stage the prompt asks about.", "",
         "## Per trial", "", "| db | task | run | prompts | y | n | interrupted / none |", "|---|---|---|---|---|---|---|"]
    for (db, task, run, _), rs in trials.items():
        L.append(f"| {db} | {task} | {run} | {len(rs)} | {sum(r['answer'] == 'y' for r in rs)} "
                 f"| {sum(r['answer'] == 'n' for r in rs)} | {sum(r['answer'] not in ('y', 'n') for r in rs)} |")
    by = collections.Counter((r["stage"], r["answer"]) for r in rows)
    L += ["", "## By stage", "", "| stage | prompts | y | n | other |", "|---|---|---|---|---|"]
    for st in KIND:
        n = sum(v for (s, _), v in by.items() if s == st)
        L.append(f"| {st} | {n} | {by[(st, 'y')]} | {by[(st, 'n')]} | {n - by[(st, 'y')] - by[(st, 'n')]} |")
    for (db, task, run, trial), rs in trials.items():
        L += ["", f"## {db} {task} run{run}", "", f"`{trial}`", "",
              "| # | stage | answer | top-1 (columns → row) | stddev | next-stage est. |", "|---|---|---|---|---|---|"]
        for r in rs:
            t1 = f"{cut(r['top1_cols'], 120)} → **{cut(r['top1_row'], 140)}**" if r["top1_row"] else "–"
            L.append(f"| {r['prompt']} | {r['stage']} | **{r['answer']}** | {t1} | {cut(r['stddev'], 160) or '–'} "
                     f"| {cut(r['next_est'], 90)} |")
    open(os.path.join(RM, "probe_answers.md"), "w").write("\n".join(L) + "\n")


if __name__ == "__main__":
    main()
