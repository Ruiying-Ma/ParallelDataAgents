#!/usr/bin/env python3
"""Count the queries each trial of the noloop ablation (results_ablation/noloop/) ran on the database,
following results_main/loop_query_counts.md.

noloop = the sample-augmented wrapper with only ``con.execute`` (no ``con.loop``). Every
``con.execute`` call runs its query on the small sample (S1..S5 in parallel, one query), shows the
result, then offers to escalate to the larger sample and then to the full data ([Y/N] each). From
the first prompt on, the remaining tiers run SPECULATIVELY in the background while the agent decides,
so a query can reach the larger sample / full data even when the agent answers N.

Per noloop trial, from duckloop_events.jsonl (one ``loop_id`` per ``con.execute`` call):
  calls      con.execute calls that reached the wrapper (an ``exec_start`` on the small sample);
  stage 1    small sample: ran to end (``exec_end``) / errored or cut off (no ``exec_end``);
  stage 2    larger sample: ran to end / stopped mid-way (started, no ``exec_end``: the speculative
             run was stopped, or the process ended);
  stage 3    full data: ran to end / stopped mid-way;
  approved   the agent's Y answers at the larger-sample / full-data prompts.
Each call is labelled by its SQL (data / metadata / control / explain / in-memory / validation, as in
count_vanilla_queries.py): the trace's processes are re-run against the mock ``duckdb`` and the
statements a process sent are matched, in order, to the wrapper calls whose events fall in that
process's time window. A process whose statement count differs from its call count leaves its calls
"?" (unlabelled).

The vanilla and loop trials of the folder are the same trials as in results_main/, so their counts
are read from results_main/ (vanilla: vanilla_query_counts_replay.md method A + vanilla_query_counts.md
method B; loop: loop_query_counts_loops.tsv).

Writes results_ablation/noloop/query_counts.md and query_counts_calls.tsv (one row per con.execute call).

Usage: python analysis/count_noloop_queries.py
"""
import collections
import csv
import glob
import json
import os
import re
import statistics as st
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from count_loop_queries import processes  # noqa: E402
from count_vanilla_queries import _norm, analyze, label  # noqa: E402
import shlex  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AB = os.path.join(ROOT, "results_ablation", "noloop")
RM = os.path.join(ROOT, "results_main")
TASKS = [("correlated_pairs", "cp"), ("gender_spending_pattern", "gsp")]
LABELS = ["data", "metadata", "control", "explain", "in-memory", "validation", "?"]
DELIVERABLES = ("correlated_pairs.sql", "shopping_attributes.sql")
HEREDOC_RE = re.compile(r"cat\s*>\s*(\S+)\s*<<-?\s*(['\"]?)(\w+)\2[^\n]*\n(.*?)\n\3[ \t]*(?:\n|$)", re.S)
SQLISH = re.compile(r"^\s*(select|with|describe|show|pragma|set|explain|summarize|from)\b", re.I)


def file_writes(procs):
    """{ordinal: {basename: content}}: the .sql/.py files written by each process's command
    (``cat > f <<TAG`` heredocs and ``printf '%s\\n' ... > f``), cumulative in trace order."""
    vfs, out = {}, {}
    for pr in procs:
        cmd = pr["cmd"]
        for m in HEREDOC_RE.finditer(cmd):
            vfs[os.path.basename(m.group(1))] = m.group(4)
        for m in re.finditer(r"printf\s+'%s\\n'\s+(.*?)\s*>\s*(\S+)", cmd, re.S):
            try:
                vfs[os.path.basename(m.group(2))] = "\n".join(shlex.split(m.group(1)))
            except ValueError:
                pass
        out[pr["ordinal"]] = dict(vfs)
    return out


def sql_from_cmd(pr, files):
    """The single SQL statement a runner-script command sends: an argument that looks like SQL,
    or the content of a .sql file passed as argument / stdin. None if not recognisable."""
    cmd = HEREDOC_RE.sub("", pr["cmd"])
    segs = []
    for line in cmd.split("\n"):   # a line, or its && / ; / || pieces when quoting allows
        segs.append(line)
        segs += re.split(r"&&|;|\|\|", line)
    for seg in segs:
        try:
            toks = shlex.split(seg)
        except ValueError:
            continue
        if not any(t.startswith("python") for t in toks):
            continue
        for i, t in enumerate(toks):
            m = re.fullmatch(r"\$\(cat\s+(\S+)\)", t.strip())
            if m and os.path.basename(m.group(1)) in files:   # python explore.py "$(cat q.sql)"
                name = os.path.basename(m.group(1))
                return files[name], name
            if SQLISH.match(t):
                return t, None
            if t.endswith(".sql") and (i == 0 or toks[i - 1] != ">"):
                name = os.path.basename(t)
                if name in files:
                    return files[name], name
    return None, None


def run_id(trial):
    return next(int(m.group(1)) for f in os.listdir(trial) if (m := re.search(r"_run(\d+)\.jsonl$", f)))


def verdicts():
    v = {}
    for line in open(os.path.join(AB, "verdicts.tsv")):
        if not line.startswith("#") and line.strip():
            p = line.rstrip("\n").split("\t")
            v[p[0]] = p[1]
    return v


# ── noloop: wrapper events -> calls ──────────────────────────────────────────
def exec_calls(trial):
    by_id = collections.OrderedDict()
    for line in open(os.path.join(trial, "duckloop_events.jsonl")):
        e = json.loads(line)
        by_id.setdefault(e["loop_id"], []).append(e)
    calls = []
    for lid, evs in by_id.items():
        kinds = [(e["event"], e.get("kind")) for e in evs]
        if ("exec_start", "sample") not in kinds:
            continue
        c = {"loop_id": lid, "t": min(e["wall"] for e in evs)}
        for k in ("sample", "large", "full"):
            c[f"{k}_start"] = kinds.count(("exec_start", k))
            c[f"{k}_end"] = kinds.count(("exec_end", k))
        for k in ("large", "full"):
            c[f"yes_{k}"] = sum(e["event"] == "answer" and e.get("prompt") == f"exec_{k}" and bool(e.get("proceed"))
                                for e in evs)
        calls.append(c)
    return sorted(calls, key=lambda c: c["t"])


def label_calls(trial, calls):
    """Attach the SQL label of each call: match the mock-replay statements of a process, in order,
    to the calls that fall in the process's time window."""
    procs = processes(os.path.join(trial, "raw_trace.jsonl"))
    by_ord = {pr["ordinal"]: pr for pr in procs}
    writes = file_writes(procs)
    rows = analyze(trial)   # mock replay: statements per process (ordinal), with labels
    stmts = collections.defaultdict(list)
    for r in rows:
        if r["status"] != "unverified":
            stmts[r["proc"]].append(r)
    win = []
    for pr in procs:
        end = max([ts for ts, _ in pr["chunks"]] or [pr["t0"]])
        win.append((pr["t0"], end + 5.0, pr["ordinal"]))
    per_proc = collections.defaultdict(list)
    for c in calls:
        cand = [w for w in win if w[0] <= c["t"] <= w[1]]
        c["proc"] = max(cand)[2] if cand else None
        per_proc[c["proc"]].append(c)
    for proc, cs in per_proc.items():
        ss = stmts.get(proc, [])
        ok = proc is not None and len(ss) == len(cs)
        for i, c in enumerate(cs):
            c["label"] = ss[i]["label"] if ok else "?"
            c["sql"] = ss[i]["sql"] if ok else ""
            c["label_src"] = "mock" if ok else ""
        if not ok and proc is not None and len(cs) == 1:
            # runner script (``python explore.py "<SQL>"`` / ``python run_query.py q.sql``) that the mock
            # could not rebuild: recover the statement from the command line or the written .sql file
            sql, fname = sql_from_cmd(by_ord[proc], writes.get(proc, {}))
            if sql:
                lab = "validation" if fname in DELIVERABLES else label(sql, "duck", set())
                cs[0].update(label=lab, sql=sql, label_src="command")
    return calls


def noloop_trial(trial):
    calls = label_calls(trial, exec_calls(trial))
    t = {"calls": len(calls)}
    for k in ("sample", "large", "full"):
        t[f"{k}_end"] = sum(c[f"{k}_end"] > 0 for c in calls)
        t[f"{k}_cut"] = sum(c[f"{k}_start"] > 0 and c[f"{k}_end"] == 0 for c in calls)
    for k in ("large", "full"):
        t[f"yes_{k}"] = sum(c[f"yes_{k}"] > 0 for c in calls)
    t["labels"] = collections.Counter(c["label"] for c in calls)
    data = [c for c in calls if c["label"] == "data"]
    for k in ("sample", "large", "full"):
        t[f"data_{k}"] = sum(c[f"{k}_end"] > 0 for c in data)
    return t, calls


# ── vanilla / loop: counts already computed for results_main ─────────────────
def md_table(path, first_header):
    """Rows of the first markdown table whose header starts with ``first_header``."""
    lines, rows, on = open(path).read().splitlines(), [], False
    for l in lines:
        if l.startswith(first_header):
            hdr = [h.strip() for h in l.strip("|").split("|")]
            on = True
            continue
        if on:
            if not l.startswith("|"):
                break
            if l.startswith("|---"):
                continue
            rows.append(dict(zip(hdr, [x.strip() for x in l.strip("|").split("|")])))
    return rows


def vanilla_counts():
    a = {(r["task"], int(r["run"])): r for r in md_table(os.path.join(RM, "vanilla_query_counts_replay.md"), "| engine | task | run |")
         if r["engine"] == "DuckDB"}
    b = {(r["task"], int(r["run"])): r for r in md_table(os.path.join(RM, "vanilla_query_counts.md"), "| engine | task | run |")
         if r["engine"] == "DuckDB"}
    return a, b


def loop_counts():
    g = collections.defaultdict(lambda: {"probes": 0, "issued": 0, "s12": 0, "s3": 0})
    for r in csv.DictReader(open(os.path.join(RM, "loop_query_counts_loops.tsv")), delimiter="\t"):
        if r["engine"] != "DuckDB" or r["status"] == "error":
            continue
        d = g[(r["task"], int(r["run"]))]
        d["probes"] += 1
        d["issued"] += int(r["issued"] or 0)
        d["s12"] += sum(int(r[f"s{i}_{x}"] or 0) for i in (1, 2) for x in ("end", "killed", "hidden"))
        d["s3"] += sum(int(r[f"s3_{x}"] or 0) for x in ("end", "killed", "hidden"))
    return g


def num(s):
    """'**≥28 (≈58)**' -> (28, 58); '15' -> (15, 15)."""
    s = s.replace("*", "").replace(",", "")
    m = re.match(r"≥(\d+) \(≈(\d+)\)", s)
    return (int(m.group(1)), int(m.group(2))) if m else (int(s), int(s))


def main():
    V = verdicts()
    va, vb = vanilla_counts()
    lc = loop_counts()
    trial_rows, call_rows, setting = [], [], collections.defaultdict(list)
    loop_exec = {}
    for folder, task in TASKS:
        for trial in sorted(glob.glob(os.path.join(AB, folder, "*"))):
            if not os.path.isdir(trial):
                continue
            name, run = os.path.basename(trial), run_id(trial)
            mode = "noloop" if "noloop" in name else "loop" if "duckloop" in name else "vanilla"
            if mode == "loop":   # its own con.execute calls (validation / exploration), unlabelled
                ec = exec_calls(trial)
                loop_exec[(task, run)] = {k: sum(c[f"{k}_end"] > 0 for c in ec) for k in ("sample", "large", "full")}
                loop_exec[(task, run)]["calls"] = len(ec)
            if mode != "noloop":
                setting[(task, mode)].append(run)
                continue
            t, calls = noloop_trial(trial)
            t.update(task=task, run=run, verdict=V.get(name, "?"))
            trial_rows.append(t)
            setting[(task, mode)].append(run)
            for c in calls:
                call_rows.append({"task": task, "run": run, **{k: c.get(k, "") for k in (
                    "loop_id", "proc", "label", "label_src", "sample_start", "sample_end", "large_start", "large_end",
                    "full_start", "full_end", "yes_large", "yes_full", "sql")}})
            print(task, run, {k: v for k, v in t.items() if k not in ("labels",)}, dict(t["labels"]), flush=True)

    cols = ["task", "run", "loop_id", "proc", "label", "label_src", "sample_start", "sample_end", "large_start", "large_end",
            "full_start", "full_end", "yes_large", "yes_full", "sql"]
    with open(os.path.join(AB, "query_counts_calls.tsv"), "w") as f:
        f.write("\t".join(cols) + "\n")
        for r in call_rows:
            f.write("\t".join((" ".join(str(r[c]).split())[:300] if c == "sql" else str(r[c]).replace("\t", " "))
                               for c in cols) + "\n")

    L = ["# noloop ablation: queries run by the database (vanilla vs. noloop vs. loop)", "",
         "DuckDB sf10, cp and gsp, the 18 trials of `noloop_summary.md`. Follows "
         "`results_main/loop_query_counts.md`. Generated by `analysis/count_noloop_queries.py`; one row per "
         "noloop `con.execute` call in `query_counts_calls.tsv`.", "",
         "## noloop trials", "",
         "Every `con.execute` call runs its query on the small sample (S1..S5 in parallel, counted as one query), "
         "shows the result, then offers to escalate to the larger sample and then to the full data ([Y/N] each). "
         "From the first prompt on, the remaining tiers run **speculatively** in the background while the agent "
         "decides, so a query can reach the larger sample and the full data even when the agent answers N. "
         "Counts come from `duckloop_events.jsonl` (one entry per call), so they are exact.", "",
         "- **calls**: `con.execute` calls that reached the wrapper.",
         "- **stage 1 / 2 / 3**: queries run on the small sample / larger sample / full data, as "
         "`ran to end (+ c cut)`: c started but did not finish (an error on the small sample; a speculative run "
         "stopped when the agent answered, or the process ended).",
         "- **Y large / Y full**: the agent's Y answers at the larger-sample / full-data prompts (the rest of the "
         "stage-2/3 runs were speculative).",
         "- **data calls**: calls whose SQL is over the warehouse data (not metadata / control / EXPLAIN / "
         "in-memory / validation), labelled by matching the mock replay's statements (as in "
         "`count_vanilla_queries.py`) to the calls of each process in order; `?` = a process whose statement "
         "count did not match its call count. When the mock could not rebuild a one-call process (a runner script "
         "such as `python explore.py \"<SQL>\"` or `python run_query.py q.sql`), the statement is recovered from "
         "the command line or from the `.sql` file written earlier in the trace (running the deliverable file = "
         "validation).", "",
         "| task | run | verdict | calls | data calls | stage 1 (small) | stage 2 (larger) | stage 3 (full) | "
         "Y large | Y full | labels |",
         "|---|---|---|---|---|---|---|---|---|---|---|"]

    def cell(t, k):
        return f"{t[k + '_end']}" + (f" (+ {t[k + '_cut']} cut)" if t[k + "_cut"] else "")

    for t in trial_rows:
        labs = ", ".join(f"{lab} {t['labels'][lab]}" for lab in LABELS if t["labels"].get(lab))
        L.append(f"| {t['task']} | {t['run']} | {t['verdict']} | {t['calls']} | {t['labels'].get('data', 0)} | "
                 f"{cell(t, 'sample')} | {cell(t, 'large')} | {cell(t, 'full')} | {t['yes_large']} | "
                 f"{t['yes_full']} | {labs} |")

    # ── comparison ──
    L += ["", "## Queries per (task, agent setup)", "",
          "Means over each setting's runs (DuckDB sf10).",
          "- **vanilla**: data statements that ran on the full data without error. Method A = replay on the real "
          "database (`results_main/vanilla_query_counts_replay.md`); method B = mock replay, `≥certain (≈estimate)` "
          "(`results_main/vanilla_query_counts.md`).",
          "- **noloop**: `con.execute` calls (all labels, in parentheses) and their **data** calls: issued, and run "
          "on the small sample / larger sample / full data (ran to end; speculative runs included).",
          "- **loop**: successful `con.loop` calls (#Probes) with their queries specified (#Issued, Σ N), run in the "
          "small-sample pass (stage 1 + 2) and on the larger sample (stage 3), from "
          "`results_main/loop_query_counts_loops.tsv`; plus the trial's own `con.execute` calls (all labels; "
          "exploration and validation), counted from its `duckloop_events.jsonl` like noloop's: `+ e exec` on the "
          "larger sample, and the full-data runs.",
          "- A loop query is one rendered candidate; a vanilla / noloop / `con.execute` query is one SQL statement, "
          "which often packs many candidates.", "",
          "| task | agent setup | runs | #Probes | con.execute calls | #Issued queries | run on small sample | "
          "run on larger sample | run on full data |",
          "|---|---|---|---|---|---|---|---|---|"]
    for _, task in TASKS:
        vr = setting[(task, "vanilla")]
        a = [num(va[(task, r)]["data"])[0] for r in vr]
        b = [num(vb[(task, r)]["data"]) for r in vr]
        bc, be = st.mean(x[0] for x in b), st.mean(x[1] for x in b)
        vv = f"{st.mean(a):.1f} (A); ≥{bc:.1f} (≈{be:.1f}) (B)"
        L.append(f"| {task} | vanilla | {len(vr)} | – | – | {vv} | – | – | {vv} |")
        nt = [t for t in trial_rows if t["task"] == task]
        m = lambda k: st.mean(t[k] for t in nt)
        nd = st.mean(t["labels"].get("data", 0) for t in nt)
        L.append(f"| {task} | noloop | {len(nt)} | – | {nd:.1f} data ({m('calls'):.1f} all) | {nd:.1f} | "
                 f"{m('data_sample'):.1f} | {m('data_large'):.1f} | {m('data_full'):.1f} |")
        lr = setting[(task, "loop")]
        g = [lc[(task, r)] for r in lr]
        e = [loop_exec[(task, r)] for r in lr]
        me = lambda k: st.mean(x[k] for x in e)
        L.append(f"| {task} | loop | {len(lr)} | {st.mean(x['probes'] for x in g):.1f} | {me('calls'):.1f} all | "
                 f"{st.mean(x['issued'] for x in g):,.1f} | {st.mean(x['s12'] for x in g):,.1f} | "
                 f"{st.mean(x['s3'] for x in g):,.1f} + {me('large'):.1f} exec | {me('full'):.1f} exec |")
    out = os.path.join(AB, "query_counts.md")
    open(out, "w").write("\n".join(L) + "\n")
    print(out)


if __name__ == "__main__":
    main()
