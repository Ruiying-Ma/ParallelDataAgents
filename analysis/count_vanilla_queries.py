#!/usr/bin/env python3
"""Count the SQL statements each sf10 VANILLA trial in results_main/ ran on the database.

Vanilla agents have no con.loop: they send SQL through Python (``con.execute`` / ``cur.execute``,
often inside ``for`` loops) or the ``duckdb`` / ``psql`` CLI. Re-using count_loop_queries.py's trace
parsing and sandbox replay:

1. Every Python program the agent launched is re-run against mock ``duckdb`` / ``psycopg`` /
   ``psycopg2`` modules that record each statement sent (and the script line that sent it)
   without touching a database; CLI statements are read from the command line / heredoc /
   ``-f`` / ``<`` file.
2. Success comes from the real run: a process that exited 0 ran all its statements. A program
   that crashed is replayed up to the crash -- the failing statement is found by the error's
   ``LINE n: ...`` SQL snippet or the traceback's line; a non-DB error stops the mock at the
   traceback line (first time it is reached, so a crash inside a loop is a lower bound).
   Statements of a process that never finished (killed, timed out, Ctrl-C, abandoned) are
   counted apart as "incomplete" (upper bound: the mock runs them all).
3. Each successful statement is labelled:
   metadata   catalog / schema lookups (information_schema, pg_catalog, duckdb_tables(), DESCRIBE,
              SHOW, psql \\d ...), version / settings reads;
   control    SET / RESET / PRAGMA / BEGIN / COMMIT / LOAD ...;
   explain    EXPLAIN [ANALYZE];
   in-memory  sent to an in-memory DuckDB (pandas post-processing), not the warehouse;
   validation the text of a .sql file the agent wrote, or the task's deliverable (running the
              final answer / a saved query file);
   data       everything else: queries over the warehouse data.
4. Two units: statements, and statements with the top-level UNION / UNION ALL branches counted
   as separate candidates (agents pack many hypotheses into one statement). Unions inside CTEs or
   subqueries are not expanded (they usually combine channels, not candidates).

Writes results_main/vanilla_query_counts.md (per trial, per setting, and the loop-vs-vanilla
table) and results_main/vanilla_query_counts_statements.tsv (one row per statement).

Usage: python analysis/count_vanilla_queries.py
"""
import csv
import glob
import json
import os
import re
import sys

import duckdb   # the real one, only for parsing SQL here (the mock replaces it in the replays)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from count_loop_queries import ENGINE_NAME, RM, TASK_SHORT, mock_run, processes, verdicts  # noqa: E402

MOCK_SRC = r'''
import json, os, sys
_OUT, _PROG = os.environ["MOCK_OUT"], os.environ["MOCK_PROG"]
_CRASH = json.loads(os.environ.get("MOCK_CRASH") or "null")
_n = lambda s: " ".join(str(s).lower().split())

class _Stop(BaseException):   # not caught by the resilient rewrite's ``except Exception``
    pass

_flags = {"swallowed": 0, "iter_result": 0, "ctl": 0}
def _ctl():   # the program steered its control flow by a (mock) query result
    _flags["ctl"] += 1
def _mock_swallow(e):
    if isinstance(e, _Stop):
        raise e
    _flags["swallowed"] += 1
import atexit
import ast as _ast

def _mock_exec_resilient(src, filename):
    """Wrap every statement (at every nesting level) in ``try: ... except Exception as _e:
    _mock_swallow(_e)``, so a failure caused by mock results skips that statement only, and run
    it as ``__main__`` under ``filename`` with the original line numbers."""
    tree = _ast.parse(src, filename)
    keep = (_ast.Import, _ast.ImportFrom, _ast.FunctionDef, _ast.AsyncFunctionDef, _ast.ClassDef,
            _ast.Global, _ast.Nonlocal, _ast.Return, _ast.Break, _ast.Continue, _ast.Pass)

    def wrap(stmts):
        out = []
        for st in stmts:
            for field in ("body", "orelse", "finalbody"):
                if isinstance(getattr(st, field, None), list) and getattr(st, field):
                    setattr(st, field, wrap(getattr(st, field)))
            for h in getattr(st, "handlers", []) or []:
                h.body = wrap(h.body)
            if isinstance(st, keep):
                out.append(st)
                continue
            t = _ast.Try(body=[st], handlers=[_ast.ExceptHandler(
                type=_ast.Name("Exception", _ast.Load()), name="_e",
                body=[_ast.Expr(_ast.Call(_ast.Name("_mock_swallow", _ast.Load()),
                                          [_ast.Name("_e", _ast.Load())], []))])],
                orelse=[], finalbody=[])
            out.append(_ast.copy_location(t, st))
        return out

    tree.body = wrap(tree.body)
    code = compile(_ast.fix_missing_locations(tree), filename, "exec")
    exec(code, {"__name__": "__main__", "__file__": filename, "_mock_swallow": _mock_swallow,
                "__builtins__": __builtins__})
atexit.register(lambda: open(_OUT, "a").write(json.dumps({"flags": _flags}) + "\n"))

def _line():
    fr = sys._getframe(2)
    while fr is not None and fr.f_code.co_filename != _PROG:
        fr = fr.f_back
    return fr.f_lineno if fr is not None else None

def _rec(sql, db, n=1):
    line, fail = _line(), False
    if _CRASH and _CRASH.get("db"):
        snip = _CRASH.get("snippet")
        if (snip and snip in _n(sql)) or (not snip and _CRASH.get("line") == line):
            fail = True
    for _ in range(n):
        with open(_OUT, "a") as f:
            f.write(json.dumps({"sql": str(sql)[:50000], "line": line, "db": db, "fail": fail,
                                "certain": not (_flags["ctl"] or _flags["swallowed"])}) + "\n")
    if fail:
        raise _Stop("replayed crash")

if _CRASH and not _CRASH.get("db") and _CRASH.get("line"):
    def _tr(frame, event, arg):
        if frame.f_code.co_filename != _PROG:
            return None
        def _local(fr, ev, a):
            if ev == "line" and fr.f_lineno == _CRASH["line"]:
                raise _Stop("replayed crash")
            return _local
        return _local
    sys.settrace(_tr)

class R:
    "A permissive stand-in for any query result."
    def __getattr__(self, k): return R()
    def __call__(self, *a, **k): return R()
    def __iter__(self): _flags["iter_result"] += 1; _ctl(); return iter(())
    def __len__(self): _ctl(); return 0
    def __getitem__(self, k): return R()
    def __setitem__(self, k, v): pass
    def __contains__(self, k): _ctl(); return False
    def __bool__(self): _ctl(); return False
    def __str__(self): return ""
    def __repr__(self): return ""
    def __format__(self, spec): return ""
    def __float__(self): return 0.0
    def __int__(self): _ctl(); return 0
    def __index__(self): _ctl(); return 0
    def __round__(self, n=None): return 0
    def __hash__(self): return 0
    def __eq__(self, o): _ctl(); return False
    def __enter__(self): return self
    def __exit__(self, *a): return False
for _op in ("add", "sub", "mul", "truediv", "floordiv", "mod", "pow", "and", "or", "xor"):
    setattr(R, f"__{_op}__", lambda self, o: R())
    setattr(R, f"__r{_op}__", lambda self, o: R())
def _cmp(self, o):
    _ctl()
    return False
for _op in ("lt", "le", "gt", "ge", "ne"):
    setattr(R, f"__{_op}__", _cmp)
R.__neg__ = R.__pos__ = R.__abs__ = lambda self: R()

class Con(R):
    def __init__(self, db): self._db = db
    def execute(self, sql, *a, **k): _rec(sql, self._db); return self
    sql = query = execute
    def executemany(self, sql, seq=(), *a, **k):
        try: n = len(seq)
        except TypeError: n = 1
        _rec(sql, self._db, max(n, 1)); return self
    def cursor(self, *a, **k): return self
    def fetchall(self): return R()
    def fetchone(self): return R()
    def fetchmany(self, *a, **k): return R()
    def df(self): return R()
    def __getattr__(self, k): return R()

def connect(*a, **k):
    db = a[0] if a else k.get("database", k.get("dbname", k.get("conninfo", "")))
    return Con("memory" if __name__ == "duckdb" and (not db or db == ":memory:") else "warehouse")

_default = None
def _dflt():
    global _default
    if _default is None:
        _default = Con("memory")
    return _default
def sql(q, *a, **k): return _dflt().execute(q)
query = execute = sql

class _Any(Exception):
    def __getattr__(self, k): return R()

def __getattr__(name):   # psycopg.errors.X, duckdb.DuckDBPyConnection, psycopg.sql.SQL ...
    return type(name, (_Any,), {}) if name[:1].isupper() else R()

import types as _types
for _sub in ("rows", "sql", "errors", "extras", "extensions", "pool", "typing"):
    _m = _types.ModuleType(f"{__name__}.{_sub}")
    _m.__getattr__ = __getattr__
    sys.modules[_m.__name__] = _m
    globals()[_sub + "_"] = _m
'''

def resilient(src):
    """Run the program through the mock's resilient executor (see ``_mock_exec_resilient``),
    keeping its original line numbers."""
    return ("import os, duckdb as _mock\n"
            f"_mock._mock_exec_resilient({src!r}, os.environ['MOCK_PROG'])\n")


META_RE = re.compile(r"information_schema|pg_catalog|\bpg_(class|attribute|stats|tables|indexes|namespace|"
                     r"stat\w*|size\w*|total_relation_size|relation_size|database|settings|type|proc|views)\b|"
                     r"duckdb_(tables|columns|settings|constraints|indexes|views|schemas|databases|functions|"
                     r"extensions|memory|temporary_files)|sqlite_master|^\s*(describe|show|summarize\s+\w+\s*;?$)|"
                     r"^\s*\\\\|\bversion\s*\(\)|current_setting|^\s*select\s+count\(\*\)\s+from\s+\w+\s*;?\s*$",
                     re.I | re.M)
CONTROL_RE = re.compile(r"^\s*(set|reset|pragma|begin|commit|rollback|start\s+transaction|load|install|"
                        r"checkpoint|analyze|vacuum|discard|attach|detach|use)\b", re.I)


def _norm(sql):
    sql = re.sub(r"--[^\n]*", "", sql)
    return " ".join(sql.lower().split()).rstrip("; ")


def split_sql(text):
    """Statements of a SQL script; psql backslash commands are kept as their own statements."""
    out, buf = [], []
    for line in text.split("\n"):
        if line.strip().startswith("\\"):
            out.append(line.strip())
        else:
            buf.append(line)
    body = "\n".join(buf)
    try:
        out += [s.query.strip() for s in duckdb.extract_statements(body) if s.query.strip()]
    except Exception:
        out += [s.strip() for s in re.split(r";\s*(?:\n|$)", body) if s.strip()]
    return out


def union_branches(sql):
    """Branches of the statement's top-level UNION / UNION ALL (1 if none)."""
    def leaves(node):
        if node.get("type") == "SET_OPERATION_NODE" and node.get("setop_type") == "UNION":
            kids = node.get("children") or [node.get("left"), node.get("right")]
            return sum(leaves(k) for k in kids if k)
        return 1
    try:
        j = json.loads(duckdb.sql("SELECT json_serialize_sql(?::VARCHAR)", params=[sql]).fetchone()[0])
        if not j.get("error"):
            return leaves(j["statements"][0]["node"])
    except Exception:
        pass
    try:
        import sqlglot
        from sqlglot import exp
        tree = sqlglot.parse_one(sql, read="postgres")

        def gl(e):
            return gl(e.left) + gl(e.right) if isinstance(e, exp.Union) else 1
        return gl(tree)
    except Exception:
        return 1


def label(sql, db, sql_files):
    t = sql.strip()
    if db == "memory":
        return "in-memory"
    if t.startswith("\\"):
        return "metadata"
    if re.match(r"^\s*explain\b", t, re.I):
        return "explain"
    if CONTROL_RE.match(t):
        return "control"
    if META_RE.search(t):
        return "metadata"
    if _norm(t) in sql_files:
        return "validation"
    return "data"


TB_RE = re.compile(r"Traceback \(most recent call last\):\n((?:[ \t].*\n|\n)*)(.*)")
DB_ERR_RE = re.compile(r"duckdb|psycopg|Binder Error|Parser Error|Catalog Error|Conversion Error|"
                       r"Invalid Input Error|Out of Memory|IO Error|Error: |ERROR:", re.I)


def crashes(pr):
    """[(program file label, crash dict)] for the tracebacks in a process's output, in order."""
    text = "".join(b for _, b in pr["chunks"])
    out = []
    for m in TB_RE.finditer(text):
        frames = re.findall(r'File "([^"]+)", line (\d+), in (\S+)', m.group(1))
        user = [(f, int(l)) for f, l, _ in frames if not ("/lib/python" in f or "site-packages" in f)]
        last = m.group(2).strip()
        if last.startswith("KeyboardInterrupt"):
            out.append((None, {"interrupt": True}))
            continue
        f, line = user[-1] if user else ("?", None)
        after = text[m.end():m.end() + 2000]
        snip = re.search(r"LINE \d+: (.+)", after)
        snippet = None
        if snip:
            s = snip.group(1).strip().strip(".").strip()
            s = " ".join(s.lower().split())
            snippet = s[:60] if len(s) >= 12 else None
        is_db = bool(DB_ERR_RE.search(last)) and "Traceback" not in last
        lab = "-c" if f == "<string>" else ("heredoc" if f == "<stdin>" else os.path.basename(f))
        out.append((lab, {"db": is_db, "line": line, "snippet": snippet, "error": last[:150]}))
    return out


def analyze(trial):
    procs = processes(os.path.join(trial, "raw_trace.jsonl"))
    sql_seen = set()
    base = os.path.join(trial, "work") if os.path.isdir(os.path.join(trial, "work")) else trial
    final_sql = {_norm(open(f).read()) for f in glob.glob(os.path.join(base, "*.sql"))}
    plan = {}   # (ordinal, prog index) -> crash dict, for the replays

    pg_env = {"PGDATABASE": "warehouse", "PGHOST": "localhost", "PGPORT": "5432", "PGUSER": "postgres",
              "PGPASSWORD": "", "PGOPTIONS": ""}   # the trials' PG connection settings (values unused)

    def env_for(pr, k, lab):
        c = plan.get((pr["ordinal"], k))
        return pg_env | ({"MOCK_CRASH": json.dumps(c)} if c else {})

    # assign each traceback to the first not-yet-crashed program of its process with that label
    from count_loop_queries import programs
    proc_state = {}
    for pr in procs:
        progs = programs(pr["cmd"], pr["workdir"])
        py = [(k, it[0]) for k, it in enumerate(progs) if not it[0].startswith("__")]
        cr = crashes(pr)
        crashed_at = None
        for lab, c in cr:
            if c.get("interrupt"):
                continue
            cand = [k for k, l in py if (l == lab or os.path.basename(l) == lab) and (pr["ordinal"], k) not in plan]
            if cand:
                plan[(pr["ordinal"], cand[0])] = c
                crashed_at = cand[0] if crashed_at is None else crashed_at
        text = "".join(b for _, b in pr["chunks"])
        incomplete = (pr["exit"] is None or any(c.get("interrupt") for _, c in cr) or re.search(r"^\^C", text, re.M)
                      or (pr["exit"] not in (0, None) and not cr and not any(it[0] == "__cli__" for it in progs)))
        proc_state[pr["ordinal"]] = {"incomplete": bool(incomplete), "crashed_at": crashed_at,
                                     "exit": pr["exit"], "text": text}

    def on_cli(pr, k, tool, items, read):
        recs = []
        for kind, v in items:
            body = v if kind == "sql" else read(v)
            if body is None:
                recs.append({"sql": f"<unreadable file {v}>", "db": "warehouse", "line": None, "fail": False,
                             "unreadable": True})
                continue
            for st in split_sql(body):
                recs.append({"sql": st, "db": "warehouse", "line": None, "fail": False, "cli": tool})
        st = proc_state[pr["ordinal"]]
        if st["exit"] not in (0, None) and recs:   # stops at the first error: find it by its LINE snippet
            m = re.search(r"LINE \d+: (.+)", st["text"])
            snip = " ".join(m.group(1).strip().strip(".").lower().split())[:60] if m else None
            idx = next((i for i, r in enumerate(recs) if snip and snip in " ".join(r["sql"].lower().split())),
                       len(recs) - 1)
            recs[idx]["fail"] = True
            recs = recs[:idx + 1]
        return recs

    results, notes = mock_run(trial, procs, mock_src=MOCK_SRC, base=base, env_for=env_for, on_cli=on_cli,
                              sql_seen=sql_seen, transform=resilient)
    sql_files = final_sql | {_norm(s) for s in sql_seen}
    rows = []
    for pr in procs:
        recs = results.get(pr["ordinal"])
        st = proc_state[pr["ordinal"]]
        if recs is None:
            if notes.get(pr["ordinal"]):
                rows.append({"proc": pr["ordinal"], "status": "unverified", "label": "", "branches": 0, "certain": False,
                             "sql": "", "note": notes[pr["ordinal"]]})
            continue
        for r in recs:
            if "sql" not in r:
                continue   # the mock's per-program flags record
            if st["crashed_at"] is not None and r["prog"] > st["crashed_at"]:
                continue   # after the crashed program of an && chain: never ran
            status = "failed" if r.get("fail") else ("incomplete" if st["incomplete"] else "ok")
            lab = label(r["sql"], r.get("db"), sql_files)
            rows.append({"proc": pr["ordinal"], "status": status, "label": lab, "certain": r.get("certain", True),
                         "branches": union_branches(r["sql"]) if lab == "data" else 1,
                         "sql": " ".join(r["sql"].split())[:300], "note": notes.get(pr["ordinal"], "")})
    return rows


def main():
    V = {e: verdicts(e) for e in ENGINE_NAME}
    per_trial, all_rows = [], []
    for trial in sorted(glob.glob(os.path.join(RM, "*", "sf10", "*", "*"))):
        if "duckloop" in trial or not os.path.isdir(trial):
            continue
        engine, _, task, name = trial.split(os.sep)[-4:]
        run = next(int(m.group(1)) for f in os.listdir(trial) if (m := re.search(r"_run(\d+)\.jsonl$", f)))
        rows = analyze(trial)
        for r in rows:
            all_rows.append(dict(engine=ENGINE_NAME[engine], task=TASK_SHORT[task], run=run, **r))
        ok = [r for r in rows if r["status"] == "ok"]
        t = {"engine": ENGINE_NAME[engine], "task": TASK_SHORT[task], "run": run,
             "verdict": V[engine].get(name, "?"), "all": len(ok),
             "data": sum(r["label"] == "data" for r in ok),
             "data_branches": sum(r["branches"] for r in ok if r["label"] == "data"),
             "data_certain": sum(r["label"] == "data" and r["certain"] for r in ok),
             "data_branches_certain": sum(r["branches"] for r in ok if r["label"] == "data" and r["certain"]),
             "failed": sum(r["status"] == "failed" for r in rows),
             "incomplete": sum(r["status"] == "incomplete" for r in rows),
             "incomplete_data": sum(r["status"] == "incomplete" and r["label"] == "data" for r in rows),
             "unverified": sum(r["status"] == "unverified" for r in rows)}
        for lab in ("metadata", "control", "explain", "in-memory", "validation"):
            t[lab] = sum(r["label"] == lab for r in ok)
        per_trial.append(t)
        print(f"{engine:4} {task[:14]:14} run{run:<2} ok={t['all']:4} data={t['data']:4} (certain {t['data_certain']:4}) "
              f"(expanded {t['data_branches']:5}) meta={t['metadata']:3} val={t['validation']:3} "
              f"mem={t['in-memory']:3} failed={t['failed']:3} incomplete={t['incomplete']:3} "
              f"unverified={t['unverified']}", flush=True)

    cols = ["engine", "task", "run", "proc", "status", "label", "certain", "branches", "sql", "note"]
    with open(os.path.join(RM, "vanilla_query_counts_statements.tsv"), "w") as f:
        f.write("\t".join(cols) + "\n")
        for r in all_rows:
            f.write("\t".join(str(r[c]).replace("\t", " ") for c in cols) + "\n")
    write_md(per_trial)


def loop_groups():
    """Per (engine, task): mean #Probes, #Issued, #Runned (small-sample pass) of the loop trials,
    from count_loop_queries.py's per-call TSV."""
    rows = list(csv.DictReader(open(os.path.join(RM, "loop_query_counts_loops.tsv")), delimiter="\t"))
    trials, g = {}, {}
    for r in rows:
        trials.setdefault((r["engine"], r["task"]), set()).add(r["run"])
        if r["status"] == "error":
            continue
        d = g.setdefault((r["engine"], r["task"]), {"probes": 0, "issued": 0, "runned": 0})
        d["probes"] += 1
        d["issued"] += int(r["issued"] or 0)
        d["runned"] += sum(int(r[f"s{i}_{x}"] or 0) for i in (1, 2) for x in ("end", "killed", "hidden"))
    return {k: {kk: v / len(trials[k]) for kk, v in d.items()} for k, d in g.items()}


def write_md(per_trial):
    def rng(c, e):
        return f"{e:,}" if c == e else f"≥{c:,} (≈{e:,})"

    L = ["# sf10 vanilla trials: SQL statements run by the database (method B: mock replay with bounds)", "",
         "One row per vanilla trial in `results_main/{duck,pg}/sf10/`. Generated by "
         "`analysis/count_vanilla_queries.py` (re-using `count_loop_queries.py`'s trace parsing and replay); "
         "one row per statement in `vanilla_query_counts_statements.tsv`.", "",
         "Every Python program the agent launched was re-run against a mock `duckdb` / `psycopg` that records each "
         "statement it sends (a `for` loop of `execute` calls counts every iteration); `duckdb` / `psql` CLI "
         "statements come from the command line. Success is taken from the real run (exit code, traceback). "
         "Issued = runned: only statements that ran without error are counted.", "",
         "**Bounds.** The mock returns no real rows, so once a program steers its control flow by a query result "
         "(an `if` on it, a loop over its rows, a comparison, a count used as a loop bound, or an error the mock "
         "data caused) the replay can take a different path than the real run: stop later (an early exit on "
         "\"found it\" never fires) or earlier (a loop over result rows runs zero times). So:",
         "- `≥c`: c statements were sent before any such point -- the real run sent them too (a sound lower bound);",
         "- `(≈e)`: e statements in the whole replay, an estimate that can be too high or too low;",
         "- a single number: the program never branched on a result, so the replay count is exact.", "",
         "Columns:",
         "- **data**: ok statements over the warehouse data, i.e. excluding metadata (catalog / schema lookups), "
         "control (SET, PRAGMA, ...), EXPLAIN, in-memory (DuckDB on pandas frames) and validation (running a saved "
         ".sql file or the deliverable). The fair counterpart of the loop counts.",
         "- **data (UNION expanded)**: the same, counting each branch of a statement's top-level `UNION [ALL]` as "
         "a separate candidate (unions inside CTEs / subqueries are not expanded).",
         "- **ok**: statements without error, all labels (estimate); then the per-label counts (estimate).",
         "- **failed**: statements that raised an error. **incomplete**: statements of processes that never "
         "finished (killed, timed out, Ctrl-C, abandoned), not in ok (data ones in parentheses).", "",
         "| engine | task | run | verdict | data | data (UNION expanded) | ok | metadata | control | explain "
         "| in-memory | validation | failed | incomplete |",
         "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for t in per_trial:
        L.append(f"| {t['engine']} | {t['task']} | {t['run']} | {t['verdict']} "
                 f"| **{rng(t['data_certain'], t['data'])}** | {rng(t['data_branches_certain'], t['data_branches'])} "
                 f"| {t['all']:,} | {t['metadata']} | {t['control']} | {t['explain']} | {t['in-memory']} "
                 f"| {t['validation']} | {t['failed']} | {t['incomplete']} ({t['incomplete_data']}) |")
    groups = {}
    for t in per_trial:
        groups.setdefault((t["engine"], t["task"]), []).append(t)
    mean = {k: {kk: sum(t[kk] for t in ts) / len(ts) for kk in ts[0] if isinstance(ts[0][kk], int)} | {"n": len(ts)}
            for k, ts in groups.items()}
    LG = loop_groups()

    def mrng(c, e):
        return f"{e:,.0f}" if round(c) == round(e) else f"≥{c:,.0f} (≈{e:,.0f})"
    L += ["", "## Loop vs vanilla per (task, db, agent setup)", "",
          "Averaged across each setting's runs. Loop rows: from `loop_query_counts.md` (#Probes = successful "
          "`con.loop` calls; #Issued = Σ N; #Runned = queries run in the small-sample pass, stages 1 + 2, ran to "
          "end or killed). Vanilla rows: #Issued = #Runned = data statements that ran without error (bounds as "
          "above); UNION expanded = each top-level UNION branch counted as a candidate. Vanilla has no probes.", "",
          "| task | db | agent setup | runs | #Probes | #Issued queries | #Runned queries | vanilla, UNION expanded |",
          "|---|---|---|---|---|---|---|---|"]
    order = {k: i for i, k in enumerate(TASK_SHORT.values())}
    for (e, k) in sorted(groups, key=lambda x: (order[x[1]], x[0])):
        m = mean[(e, k)]
        lg = LG.get((e, k))
        if lg:
            L.append(f"| {k} | {e} | loop | {_loop_runs(e, k)} | {lg['probes']:.1f} | {lg['issued']:,.0f} "
                     f"| {lg['runned']:,.0f} | |")
        v = mrng(m["data_certain"], m["data"])
        L.append(f"| {k} | {e} | vanilla | {m['n']} | – | {v} | {v} | "
                 f"{mrng(m['data_branches_certain'], m['data_branches'])} |")
    open(os.path.join(RM, "vanilla_query_counts.md"), "w").write("\n".join(L) + "\n")


def _loop_runs(e, k):
    rows = csv.DictReader(open(os.path.join(RM, "loop_query_counts_loops.tsv")), delimiter="\t")
    return len({r["run"] for r in rows if r["engine"] == e and r["task"] == k})


if __name__ == "__main__":
    main()
