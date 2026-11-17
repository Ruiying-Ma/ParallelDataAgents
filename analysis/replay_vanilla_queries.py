#!/usr/bin/env python3
"""Method A for the vanilla query counts: re-run each sf10 vanilla trial's programs on the REAL database
and log every statement the engine executes (count_vanilla_queries.py, method B, used a mock).

The replay re-uses count_loop_queries.mock_run (trace parsing, sandboxed file operations, programs in
trace order) with replay_shim.py as sitecustomize: the genuine duckdb / psycopg / psycopg2 run, wrapped so
each statement is logged (start, end, ok / error). Control flow therefore follows the real data.

Faithfulness to the original run:
- database: DuckDB -> a fresh writable copy of the task's sf10 cache DB as <box>/db.duckdb (what the
  trial got); PostgreSQL -> the `warehouse` vanilla copy made fresh by replay_worker.sh, same role/env.
- time: each process gets the wall time it had in the trace. A process that was interrupted (Ctrl-C)
  or abandoned (never seen to exit) is stopped at that same point (SIGINT, then SIGKILL), so statements
  it had not finished are not counted. A process that exited on its own gets 1.5x + 60 s; hitting that
  is reported as a mismatch.
- `duckdb` / `psql` CLI commands: their statements are run in-process with the real engine.

Subcommands:
  run <trial> --engine duck|pg [--db <cache db.duckdb>] --out <json>   (on the worker)
  report                                                               (locally, from analysis/replay_out/)
"""
import argparse
import glob
import json
import os
import re
import signal
import shutil
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from count_loop_queries import ENGINE_NAME, RM, TASK_SHORT, mock_run, processes, verdicts  # noqa: E402

OUT_DIR = os.path.join(HERE, "replay_out")
PG_ENV = {"PGHOST": "localhost", "PGPORT": "5433", "PGUSER": "vanilla",
          "PGPASSFILE": os.path.expanduser("~/pg_cache/.pgpass_vanilla"), "PGDATABASE": "warehouse"}
SLACK = (1.5, 60)


def proc_budget(pr):
    """(seconds the process had in the trace, how it ended: exited / interrupted / abandoned)."""
    dur = (pr["chunks"][-1][0] - pr["t0"]) if pr["chunks"] else 0.0
    if any("\x03" in s for s in pr["stdin"]):
        return dur, "interrupted"
    if pr["exit"] is None:
        return dur, "abandoned"
    return dur, "exited"


def _lines(text):
    return [l.strip() for l in text.splitlines()
            if l.strip() and not re.search(r"\d+\.\d{2,}|secs?\b|seconds|elapsed|time", l, re.I)]


def run(trial, engine, db, out, task_files=None):
    procs = processes(os.path.join(trial, "raw_trace.jsonl"))
    base = os.path.join(trial, "work") if os.path.isdir(os.path.join(trial, "work")) else trial
    box_ref, deadline, meta = {}, {}, {}

    def box_hook(box):
        """Start from the trial's initial files: the task's own files (as the task folder has them);
        the deliverables and anything else the agent wrote are created by the replay itself."""
        box_ref["box"] = box
        if task_files:
            for dp, _, fns in os.walk(box):
                for fn in fns:
                    rel = os.path.relpath(os.path.join(dp, fn), box)
                    if os.path.isfile(os.path.join(task_files, rel)):
                        shutil.copyfile(os.path.join(task_files, rel), os.path.join(box, rel))
                    else:
                        os.remove(os.path.join(box, rel))
        if engine == "duck":
            t = time.time()
            shutil.copyfile(db, os.path.join(box, "db.duckdb"))
            print(f"  db copied in {time.time() - t:.0f}s", flush=True)

    def env_for(pr, k, label):
        return PG_ENV if engine == "pg" else {}

    def pg_cleanup():
        try:
            import psycopg
            with psycopg.connect(**{"host": PG_ENV["PGHOST"], "port": PG_ENV["PGPORT"], "user": PG_ENV["PGUSER"],
                                    "dbname": PG_ENV["PGDATABASE"], "passfile": PG_ENV["PGPASSFILE"]},
                                 autocommit=True) as c:
                c.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                          "WHERE usename = current_user AND pid <> pg_backend_pid()")
        except Exception as e:
            print(f"  pg cleanup failed: {e}", flush=True)

    def remaining(pr):
        o = pr["ordinal"]
        if o not in deadline:
            dur, how = proc_budget(pr)
            budget = dur if how != "exited" else dur * SLACK[0] + SLACK[1]
            deadline[o] = time.time() + budget
            meta[o] = {"orig_s": round(dur, 1), "how": how, "budget_s": round(budget, 1), "progs": []}
        return deadline[o] - time.time()

    def run_prog(pr, k, label, cmd, cwd, env):
        left = remaining(pr)
        m = meta[pr["ordinal"]]
        if left <= 0:
            m["progs"].append({"k": k, "label": label, "skipped": "no time left"})
            return None, "", "no time left"
        orig = "".join(b for _, b in pr["chunks"])
        miss = re.findall(r"can't open file '([^']+)'", orig)
        if label not in ("-c", "heredoc") and any(os.path.basename(x) == os.path.basename(label) for x in miss):
            m["progs"].append({"k": k, "label": label, "skipped": "could not be opened in the trace"})
            return 2, "", f"{label}: could not be opened in the trace, not run"
        t0 = time.time()
        so = os.path.join(os.path.dirname(cwd), f"stdout_{pr['ordinal']}_{k}.txt")
        with open(so, "w") as fo:
            p = subprocess.Popen(cmd, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=fo,
                                 stderr=subprocess.STDOUT, start_new_session=True)
            stopped = False
            try:
                p.wait(timeout=left)
            except subprocess.TimeoutExpired:
                stopped = True
                os.killpg(p.pid, signal.SIGINT)
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(p.pid, signal.SIGKILL)
                    p.wait()
        text = open(so, errors="replace").read()
        if engine == "pg":
            pg_cleanup()
        ol, rl = _lines(orig), set(_lines(text))
        m["progs"].append({"k": k, "label": label, "rc": p.returncode, "secs": round(time.time() - t0, 1),
                           "stopped": stopped, "out_match": round(sum(l in rl for l in ol) / len(ol), 3) if ol else None,
                           "stdout_tail": text[-3000:]})
        note = f"stopped at the trace's time ({m['how']})" if stopped else (
            f"{label} rc={p.returncode}" if p.returncode else "")
        if stopped:
            return None, text, note   # the process's later programs never started in the trace either
        if p.returncode and pr["exit"] not in (0, None):
            return None, text, note   # failed here as in the trace: assume a `&&` chain stops
        return p.returncode, text, note

    def on_cli(pr, k, tool, items, read):
        left = remaining(pr)
        from count_vanilla_queries import split_sql
        recs, m = [], meta[pr["ordinal"]]
        stmts = []
        for kind, v in items:
            body = v if kind == "sql" else read(v)
            stmts += [(s, kind) for s in split_sql(body)] if body else []
        if left <= 0 or not stmts:
            m["progs"].append({"k": k, "label": f"cli:{tool}", "skipped": "no time left" if stmts else "nothing"})
            return []
        if engine == "duck":
            import duckdb
            con = duckdb.connect(os.path.join(box_ref["box"], "db.duckdb"))
            timer = threading.Timer(left, con.interrupt)
        else:
            import psycopg
            con = psycopg.connect(**{"host": PG_ENV["PGHOST"], "port": PG_ENV["PGPORT"], "user": PG_ENV["PGUSER"],
                                     "dbname": PG_ENV["PGDATABASE"], "passfile": PG_ENV["PGPASSFILE"]},
                                  autocommit=True)
            timer = threading.Timer(left, con.cancel)
        timer.start()
        t0 = time.time()
        for s, kind in stmts:
            if s.startswith("\\") or s.startswith("."):
                continue   # psql meta-command / duckdb dot-command: not SQL sent by the agent's query
            r = {"ev": "stmt", "db": "warehouse", "sql": s, "cli": tool, "t": time.time()}
            try:
                con.execute(s)
                r["ok"] = True
            except Exception as e:
                r["ok"], r["err"] = False, f"{type(e).__name__}: {str(e)[:200]}"
            recs.append(r)
            if time.time() - t0 >= left:
                r["killed"] = not r["ok"]
                break
            if not r["ok"] and (tool == "duckdb" or kind == "sql" and tool == "psql"):
                break   # duckdb -c / psql -c stop at the first error
        timer.cancel()
        con.close()
        m["progs"].append({"k": k, "label": f"cli:{tool}", "secs": round(time.time() - t0, 1), "n": len(recs)})
        return recs

    shim = open(os.path.join(HERE, "replay_shim.py")).read()
    t = time.time()
    results, notes = mock_run(trial, procs, base=base, fake_files={"sitecustomize.py": shim}, box_hook=box_hook,
                              run_prog=run_prog, env_for=env_for, on_cli=on_cli)
    json.dump({"trial": os.path.basename(trial), "engine": engine, "secs": round(time.time() - t, 1),
               "procs": {o: {"recs": r, "note": notes.get(o, ""), **meta.get(o, {})} for o, r in results.items()},
               "notes": notes}, open(out, "w"))
    print(f"  replay done in {time.time() - t:.0f}s -> {out}", flush=True)


# ── report (local) ───────────────────────────────────────────────────────────
def statements(proc):
    """Pair the shim's start / end events into statements: status ok / failed / killed."""
    out, open_ = [], {}
    for r in proc["recs"] or []:
        if r.get("ev") == "stmt":   # CLI
            out.append({"sql": r["sql"], "db": r["db"], "n": 1,
                        "status": "ok" if r["ok"] else ("killed" if r.get("killed") else "failed"), "err": r.get("err", "")})
        elif r.get("ev") == "start":
            open_[(r["prog"], r["i"])] = r
        elif r.get("ev") == "end":
            s = open_.pop((r["prog"], r["i"]), None)
            if s is None:
                continue
            err = r.get("err", "")
            st = "ok" if r["ok"] else ("killed" if re.match(r"(KeyboardInterrupt|QueryCanceled|InterruptException)", err)
                                       or "INTERRUPT" in err.upper() else "failed")
            out.append({"sql": s["sql"], "db": s["db"], "n": s.get("n", 1), "status": st, "err": err})
    for s in open_.values():   # started, never ended: the process was stopped mid-statement
        out.append({"sql": s["sql"], "db": s["db"], "n": s.get("n", 1), "status": "killed", "err": ""})
    return out


def report():
    from count_vanilla_queries import _norm, label, split_sql, union_branches
    V = {e: verdicts(e) for e in ENGINE_NAME}
    per_trial, rows = [], []
    for f in sorted(glob.glob(os.path.join(OUT_DIR, "*.json"))):
        R = json.load(open(f))
        trial = next(iter(glob.glob(os.path.join(RM, "*", "sf10", "*", R["trial"]))))
        engine, _, task, name = trial.split(os.sep)[-4:]
        run_id = next(int(m.group(1)) for x in os.listdir(trial) if (m := re.search(r"_run(\d+)\.jsonl$", x)))
        base = os.path.join(trial, "work") if os.path.isdir(os.path.join(trial, "work")) else trial
        sql_files = {_norm(open(x).read()) for x in glob.glob(os.path.join(base, "*.sql"))}
        t = {"engine": ENGINE_NAME[engine], "task": TASK_SHORT[task], "run": run_id, "verdict": V[engine].get(name, "?"),
             "ok": 0, "data": 0, "data_branches": 0, "failed": 0, "killed": 0, "killed_data": 0,
             "metadata": 0, "control": 0, "explain": 0, "in-memory": 0, "validation": 0,
             "procs": 0, "stopped": 0, "slow": 0, "replay_s": R["secs"], "match": []}
        for o, P in R["procs"].items():
            t["procs"] += 1
            for pg in P.get("progs", []):
                if pg.get("stopped"):
                    t["stopped"] += 1
                    t["slow"] += P.get("how") == "exited"
                if pg.get("out_match") is not None:
                    t["match"].append(pg["out_match"])
            for s in statements(P):
                parts = split_sql(s["sql"]) or [s["sql"]]
                for q in parts:
                    lab = label(q, s["db"], sql_files)
                    n = s["n"]
                    br = union_branches(q) * n if lab == "data" and s["status"] == "ok" else n
                    rows.append({"engine": t["engine"], "task": t["task"], "run": run_id, "proc": o, "status": s["status"],
                                 "label": lab, "n": n, "branches": br, "sql": " ".join(q.split())[:300], "err": s["err"][:120]})
                    if s["status"] == "ok":
                        t["ok"] += n
                        if lab == "data":
                            t["data"] += n
                            t["data_branches"] += br
                        else:
                            t[lab] += n
                    elif s["status"] == "failed":
                        t["failed"] += n
                    else:
                        t["killed"] += n
                        t["killed_data"] += n * (lab == "data")
        t["match"] = sum(t["match"]) / len(t["match"]) if t["match"] else None
        per_trial.append(t)
    cols = ["engine", "task", "run", "proc", "status", "label", "n", "branches", "sql", "err"]
    with open(os.path.join(RM, "vanilla_query_counts_replay_statements.tsv"), "w") as f:
        f.write("\t".join(cols) + "\n")
        for r in rows:
            f.write("\t".join(str(r[c]).replace("\t", " ").replace("\n", " ") for c in cols) + "\n")
    write_md(per_trial)


def write_md(per_trial):
    from count_vanilla_queries import _loop_runs, loop_groups
    order = {k: i for i, k in enumerate(TASK_SHORT.values())}
    per_trial.sort(key=lambda t: (t["engine"], order[t["task"]], t["run"]))
    L = ["# sf10 vanilla trials: SQL statements run by the database (method A: replay on the real database)", "",
         "One row per vanilla trial in `results_main/{duck,pg}/sf10/`. Generated by `analysis/replay_vanilla_queries.py` "
         "(+ `replay_worker.sh` on each task's worker); one row per statement in "
         "`vanilla_query_counts_replay_statements.tsv`. Method B (mock replay with bounds) is in `vanilla_query_counts.md`.", "",
         "Every program the agent launched was re-run, in trace order with the trace's file edits, against the real "
         "sf10 database the trial used (DuckDB: a fresh copy of the cached `db.duckdb`; PostgreSQL: a fresh `warehouse` "
         "copy, same role), through a thin wrapper around the genuine `duckdb` / `psycopg` that logs each statement. "
         "So a `for` loop runs as many statements as the real data makes it run. Each process got the wall time it had "
         "in the trace: one that was interrupted or abandoned there is stopped at the same point.", "",
         "- **data**: statements that ran to completion without error over the warehouse data (labels as in method B: "
         "not metadata / control / EXPLAIN / in-memory / validation). Issued = runned.",
         "- **killed**: statements cut off because their process was stopped at the trace's time (data ones in parentheses).",
         "- **output match**: mean, over programs, of the share of the original output lines (timings dropped) that the "
         "replay printed too: how closely the replay followed the original run.",
         "- **slow**: programs that exited on their own in the trace but ran out of their time (1.5x + 60 s) here.", "",
         "| engine | task | run | verdict | data | data (UNION expanded) | ok | metadata | control | explain | in-memory "
         "| validation | failed | killed | output match | slow | replay s |",
         "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for t in per_trial:
        mt = f"{t['match']:.0%}" if t["match"] is not None else "–"
        L.append(f"| {t['engine']} | {t['task']} | {t['run']} | {t['verdict']} | **{t['data']:,}** | {t['data_branches']:,} "
                 f"| {t['ok']:,} | {t['metadata']} | {t['control']} | {t['explain']} | {t['in-memory']} | {t['validation']} "
                 f"| {t['failed']} | {t['killed']} ({t['killed_data']}) | {mt} | {t['slow']} | {t['replay_s']:,.0f} |")
    groups = {}
    for t in per_trial:
        groups.setdefault((t["engine"], t["task"]), []).append(t)
    LG = loop_groups()
    L += ["", "## Loop vs vanilla per (task, db, agent setup)", "",
          "Averaged across each setting's runs. Loop rows as in `loop_query_counts.md` (#Runned = small-sample pass, "
          "stages 1 + 2, ran to end or killed). Vanilla rows: #Issued = #Runned = data statements that completed "
          "(method A); killed = data statements cut off by the trace's time (not in #Runned).", "",
          "| task | db | agent setup | runs | #Probes | #Issued queries | #Runned queries | vanilla, UNION expanded | vanilla killed |",
          "|---|---|---|---|---|---|---|---|---|"]
    for (e, k) in sorted(groups, key=lambda x: (order[x[1]], x[0])):
        ts = groups[(e, k)]
        lg = LG.get((e, k))
        if lg:
            L.append(f"| {k} | {e} | loop | {_loop_runs(e, k)} | {lg['probes']:.1f} | {lg['issued']:,.0f} | {lg['runned']:,.0f} | | |")
        mean = lambda c: sum(t[c] for t in ts) / len(ts)  # noqa: E731
        L.append(f"| {k} | {e} | vanilla | {len(ts)} | – | {mean('data'):,.0f} | {mean('data'):,.0f} "
                 f"| {mean('data_branches'):,.0f} | {mean('killed_data'):,.1f} |")
    open(os.path.join(RM, "vanilla_query_counts_replay.md"), "w").write("\n".join(L) + "\n")
    print("\n".join(L))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("trial")
    r.add_argument("--engine", choices=("duck", "pg"), required=True)
    r.add_argument("--db")
    r.add_argument("--out", required=True)
    r.add_argument("--task-files", help="the task folder (tasks/<task>): the trial's initial files")
    sub.add_parser("report")
    a = ap.parse_args()
    if a.cmd == "run":
        run(a.trial, a.engine, a.db, a.out, a.task_files)
    else:
        report()
