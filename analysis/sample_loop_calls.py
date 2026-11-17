#!/usr/bin/env python3
"""Randomly sample successfully launched con.loop calls of the sf10 loop trials in results_main/ and save
each as a runnable script.

Per (db, task): min(5, #eligible) calls -- the first 5 of a uniform random sample of min(10, #eligible)
over all the setting's trials (seed 0), i.e. a random subset of the earlier 10-call sample;
eligible = the calls of loop_query_counts_loops.tsv that did not raise an error (ok / abandoned /
interrupted; the same calls counted as #Probes).

For each sampled call, results_main/abl/loop_calls/<db>_<task>_run<r>_call<c>/ holds:
  script.py   the agent's Python program as it was when the call ran (rebuilt by replaying the trace's
              file edits, count_loop_queries.mock_run), cut right after the statement holding the
              sampled con.loop call; full.py = the uncut program
  files/      files the program names (e.g. .sql templates) as they were at that moment
  output.txt  what the real call printed in the trace (from its estimate marker to the next call)
  meta.json   trial, process, call index, N, status, stage counts, the call's line, notes
Usage: python analysis/sample_loop_calls.py
"""
import ast
import csv
import glob
import json
import os
import random
import re
import shutil
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from count_loop_queries import (ENGINE_NAME, MOCK_SRC, RM, TASK_SHORT, loop_calls, mock_run, processes,  # noqa: E402
                                programs)

OUT = os.path.join(RM, "abl", "loop_calls")
PER_SETTING = 5
SEED = 0
MIN_N = 0

# the loop-counting mock, plus: the call's line in the program, the program source, the files it names
CAPTURE_SRC = MOCK_SRC.replace(
    '        rec = {"dep": _used[0]}',
    '''        rec = {"dep": _used[0]}
        import traceback
        prog = os.environ["MOCK_PROG"]
        rec["line"] = next((fr.lineno for fr in reversed(traceback.extract_stack()) if fr.filename == prog), None)
        src = open(prog).read()
        rec["src"] = src
        rec["files"] = {}
        for dp, _, fns in os.walk("."):
            for fn in fns:
                rel = os.path.relpath(os.path.join(dp, fn), ".")
                if fn != "__mock_prog__.py" and fn in src and os.path.getsize(rel) < 1 << 20:
                    try:
                        rec["files"][rel] = open(rel).read()
                    except Exception:
                        pass''')
assert CAPTURE_SRC != MOCK_SRC


def cut_after(src, line):
    """The program up to the end of the statement that holds `line` (innermost simple statement)."""
    tree = ast.parse(src)
    best = None
    for node in ast.walk(tree):
        if isinstance(node, ast.stmt) and not isinstance(node, (ast.For, ast.While, ast.If, ast.With, ast.Try,
                                                                ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if node.lineno <= line <= node.end_lineno and (best is None or node.lineno >= best.lineno):
                best = node
    if best is None:
        return None
    cut = "\n".join(src.splitlines()[:best.end_lineno]) + "\n"
    compile(cut, "script.py", "exec")
    return cut


def trace_source(procs, pr, trial):
    """Fallback when the replay never reached the call: the program text as the trace wrote it (the last
    write of the file before this process, or the inline -c / heredoc source)."""
    for item in programs(pr["cmd"], pr["workdir"]):
        label, src = item[0], item[1]
        if label.startswith("__") or not src:
            continue
        if src != "__FILE__":
            if ".loop(" in src:
                return src
            continue
        for q in reversed([x for x in procs if x["ordinal"] <= pr["ordinal"]]):
            for it in reversed(programs(q["cmd"], q["workdir"])):
                if it[0] == "__write__" and it[1][0] == label and ".loop(" in it[1][1]:
                    return it[1][1]
        for base in (os.path.join(trial, "work"), trial):
            f = os.path.join(base, label)
            if os.path.isfile(f) and ".loop(" in open(f).read():
                return open(f).read()
    return None


def loop_line(src, k):
    """Line of the k-th (0-based) `.loop(` call in the source, in source order."""
    calls = sorted((n.lineno, n.col_offset) for n in ast.walk(ast.parse(src))
                   if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "loop")
    return calls[min(k, len(calls) - 1)][0] if calls else None


def main():
    rows = list(csv.DictReader(open(os.path.join(RM, "loop_query_counts_loops.tsv")), delimiter="\t"))
    elig = {}
    for r in rows:
        if r["status"] != "error":
            elig.setdefault((r["engine"], r["task"]), []).append(r)
    rng = random.Random(SEED)
    picked = []
    if MIN_N:   # a fresh draw among the calls with at least MIN_N queries
        for key in sorted(elig):
            big = [r for r in elig[key] if int(r["issued"] or 0) >= MIN_N]
            picked += rng.sample(big, min(PER_SETTING, len(big)))
    else:
        for key in sorted(elig):
            # the first PER_SETTING of the original 10-call sample (seed 0): a uniform random subset of it
            picked += rng.sample(elig[key], min(10, len(elig[key])))[:PER_SETTING]

    trial_of = {}
    for t in glob.glob(os.path.join(RM, "*", "sf10", "*", "*duckloop*")):
        engine, _, task, _ = t.split(os.sep)[-4:]
        run = next(m.group(1) for f in os.listdir(t) if (m := re.search(r"_run(\d+)\.jsonl$", f)))
        trial_of[(ENGINE_NAME[engine], TASK_SHORT[task], run)] = t

    if os.path.isdir(OUT):
        shutil.rmtree(OUT)
    os.makedirs(OUT)
    by_trial = {}
    for r in picked:
        by_trial.setdefault((r["engine"], r["task"], r["run"]), []).append(r)
    index = []
    for key, rs in sorted(by_trial.items()):
        trial = trial_of[key]
        procs = processes(os.path.join(trial, "raw_trace.jsonl"))
        calls = []
        for pr in procs:
            for c in loop_calls(pr):
                c["proc"] = pr
                calls.append(c)
        calls.sort(key=lambda c: (c["ts"], c["proc"]["ordinal"], c["pos"]))
        mocks, notes = mock_run(trial, procs, mock_src=CAPTURE_SRC)
        for r in rs:
            c = calls[int(r["call"]) - 1]
            pr = c["proc"]
            assert pr["ordinal"] == int(r["proc"]), (key, r["call"])
            same = sorted([x for x in calls if x["proc"] is pr], key=lambda x: x["pos"])
            k = same.index(c)
            recs = [x for x in (mocks.get(pr["ordinal"]) or []) if "src" in x]
            rec = recs[k] if k < len(recs) else None
            name = f"{key[0].lower()}_{key[1]}_run{key[2]}_call{r['call']}"
            d = os.path.join(OUT, name)
            os.makedirs(d)
            note = []
            if rec is None:
                src = trace_source(procs, pr, trial)
                why = notes.get(pr["ordinal"]) or "no con.loop reached in the replay"
                if src is None:
                    note.append("program not rebuilt: " + why)
                else:
                    note.append(f"replay did not reach the call ({why}); program text taken from the trace, "
                                "call located by its position in the source")
                    rec = {"src": src, "line": loop_line(src, k), "files": {}}
            if rec is not None:
                open(os.path.join(d, "full.py"), "w").write(rec["src"])
                cut = None
                try:
                    cut = cut_after(rec["src"], rec["line"]) if rec.get("line") else None
                except SyntaxError as e:
                    note.append(f"cut does not compile ({e}); script.py = full program")
                if cut is None:
                    cut = rec["src"]
                    note.append("call line not found; script.py = full program")
                open(os.path.join(d, "script.py"), "w").write(cut)
                if sum(1 for x in recs if x.get("line") == rec.get("line")) > 1:
                    note.append(f"line {rec['line']} issues several con.loop calls (in a loop); this is call #"
                                f"{[x for x in recs[:k + 1] if x.get('line') == rec.get('line')].__len__()} of them")
                for fn, content in rec["files"].items():
                    os.makedirs(os.path.dirname(os.path.join(d, "files", fn)), exist_ok=True)
                    open(os.path.join(d, "files", fn), "w").write(content)
                if rec.get("n") is not None and r["n_printed"] and int(r["n_printed"]) != rec["n"]:
                    note.append(f"replay N {rec['n']} != printed N {r['n_printed']}")
            open(os.path.join(d, "output.txt"), "w").write(c["seg"])
            meta = {"engine": key[0], "task": key[1], "run": int(key[2]), "trial": os.path.relpath(trial, RM),
                    "call": int(r["call"]), "process": pr["ordinal"], "call_in_process": k + 1,
                    "line": rec.get("line") if rec else None, "status": r["status"], "issued": int(r["issued"]),
                    "n_printed": r["n_printed"] or None,
                    "stages": {f"s{i}": {x: int(r[f"s{i}_{x}"] or 0) for x in ("end", "killed", "hidden", "stopped")}
                               for i in (1, 2, 3)},
                    "cmd": pr["cmd"], "notes": note}
            json.dump(meta, open(os.path.join(d, "meta.json"), "w"), indent=2)
            index.append((name, meta))
            print(f"{name:40} N={meta['issued']:6} line={meta['line']} {'; '.join(note)}", flush=True)

    L = ["# Sampled con.loop calls", "",
         f"Generated by `analysis/sample_loop_calls.py`: per (db, task), min({PER_SETTING}, #eligible) successfully "
         f"launched `con.loop` calls (no error raised) of the sf10 loop trials in `results_main/`, uniformly at random "
         f"over all the setting's trials (seed {SEED})"
         + (f", among the calls with at least {MIN_N} queries (a fresh draw)" if MIN_N else "")
         + ". One folder per call: `script.py` (the program as it ran, cut "
         "right after the sampled call), `full.py`, `files/`, `output.txt` (what the call printed), `meta.json`.", "",
         "Scripts open the trial's database / samples as the agent did (`duckloop` / `pgloop` connection); to run "
         "one, use a project prepared like that trial.", "",
         "| folder | db | task | run | status | N (issued) | line | notes |", "|---|---|---|---|---|---|---|---|"]
    for name, m in index:
        L.append(f"| {name} | {m['engine']} | {m['task']} | {m['run']} | {m['status']} | {m['issued']:,} | {m['line']} "
                 f"| {'; '.join(m['notes'])} |")
    open(os.path.join(OUT, "README.md"), "w").write("\n".join(L) + "\n")


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-n", type=int, default=0, help="fresh draw among calls with N >= this (0: the 10-call draw)")
    ap.add_argument("--per", type=int, default=PER_SETTING)
    ap.add_argument("--out", default=OUT)
    a = ap.parse_args()
    MIN_N, PER_SETTING, OUT = a.min_n, a.per, a.out
    main()
