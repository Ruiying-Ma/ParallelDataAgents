#!/usr/bin/env python3
"""Count the con.loop queries each sf10 loop trial in results_main/ ran on the database.

For every loop trial (results_main/{duck,pg}/sf10/<task>/*duckloop*):

1. Rebuild every process the agent launched from raw_trace.jsonl: an ``exec_command`` plus the
   ``write_stdin`` calls on its session, their concatenated output, and the exit code.
2. Find every con.loop call in that output. A call that reached execution prints
   "Estimating the sweep on a sample..."; a call that failed before it (template / ``where``
   error, prefix that does not materialize) shows up only as a traceback through ``loop``.
   A call's status is ``ok`` (returned normally), ``error`` (raised), ``interrupted`` (Ctrl-C) or
   ``abandoned`` (the agent stopped polling the process, which never exited; no error was seen).
3. Count per call: issued = N, the number of rendered queries (Cartesian product of the
   loop-variable lists, filtered by ``where`` / ``distinct``), as the wrapper prints it ("8 of 61
   queries", "all 61 queries", progress rows "x/61"; the mock's N when none was printed). And the
   queries the database truly ran in each of three stages, split into ran-to-end / killed by the
   per-query timeout:
     stage 1 = the first batch on the small sample,
     stage 2 = the rest of the small-sample pass (speculative runs included),
     stage 3 = the survivors (top_k / top_p, or all) on the larger sample.
   Queries per batch come from duckloop_events.jsonl (sample / large batches); kills from the
   ``killed`` column of each stage's last progress row (that column restarts in every pass).
   A finished batch whose rows were never shown (the agent answered N after the speculative
   run finished) counts as run with an unknown split ("hidden"); a batch stopped mid-way is
   not counted, only reported as an upper bound ("stopped").
   The per-trial table sums the calls that did not raise an error ("successfully launched").
4. Cross-check N: re-run each launched Python program (inline ``-c``, heredoc or ``.py`` file,
   source rebuilt from the trace's apply_patch / ``cat > f <<EOF`` writes) against mock
   ``duckdb`` / ``psycopg`` modules whose ``loop`` renders the template with the trial's own
   ``_render_parts`` and records N, without touching any database. ``match`` /
   ``mismatch`` / ``unverified`` (program could not be rebuilt, or crashed on mock results
   before reaching the call).

Writes results_main/loop_query_counts.md (per-trial table) and
results_main/loop_query_counts_loops.tsv (one row per con.loop call).

Usage: python analysis/count_loop_queries.py
"""
import ast
import glob
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RM = os.path.join(ROOT, "results_main")
TASK_SHORT = {"correlated_pairs": "cp", "fd_hard": "fd_hard", "gender_spending_pattern": "gsp",
              "habitual_returner_discovery_v2": "hr_v2", "trend_diagnosis_a": "td_a"}
ENGINE_NAME = {"duck": "DuckDB", "pg": "PG"}
MARKER = "Estimating the sweep on a sample..."
MOCK_TIMEOUT_S = 30


# ── 1. processes from the trace ──────────────────────────────────────────────
def _epoch(ts):
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()


def processes(trace_path):
    """Every exec_command with its output chunks [(epoch, text)], exit code and stdin sent."""
    rows = [json.loads(l) for l in open(trace_path)]
    outs = {}
    for r in rows:
        p = r.get("payload") or {}
        if p.get("type") == "function_call_output":
            outs[p["call_id"]] = (_epoch(r["timestamp"]), p.get("output") or "")
    procs, live, ordinal = [], {}, 0
    for r in rows:
        p = r.get("payload") or {}
        if p.get("type") != "function_call":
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
            pr = {"ordinal": ordinal, "cmd": args.get("cmd", ""), "workdir": args.get("workdir", ""),
                  "t0": _epoch(r["timestamp"]), "chunks": [], "exit": None, "stdin": []}
            procs.append(pr)
        elif p["name"] == "write_stdin":
            pr = live.get(args.get("session_id"))
            if pr is None:
                continue
            pr["stdin"].append(args.get("chars", ""))
        else:
            continue
        pr["chunks"].append((ts, body))
        m = re.search(r"Process running with session ID (\d+)", raw)
        if m:
            live[int(m.group(1))] = pr
        m = re.search(r"Process exited with code (-?\d+)", raw)
        if m:
            pr["exit"] = int(m.group(1))
    return procs


# ── 2. con.loop calls in a process's output ──────────────────────────────────
TB_RE = re.compile(r"Traceback \(most recent call last\):\n((?:[ \t].*\n|\n)*)(.*)")
PRE_MARKER_FRAMES = ("_render_parts", "_prepare_prefix")   # raised before the marker is printed


def loop_calls(pr):
    """[{kind: 'run'|'pre', pos, ts, ...}] in output order."""
    text, starts, pos = "", [], 0
    for ts, body in pr["chunks"]:
        starts.append((pos, ts))
        text += body
        pos += len(body)

    def ts_at(i):
        return max(t for p, t in starts if p <= i) if starts else pr["t0"]

    events = []
    for m in re.finditer(re.escape(MARKER), text):
        events.append(("marker", m.start(), None))
    for m in TB_RE.finditer(text):
        frames = re.findall(r'File "([^"]+)", line \d+, in (\S+)', m.group(1))
        wrapper = [fn for f, fn in frames if "/duckloop/" in f or "/pgloop/" in f]
        last = m.group(2).strip()
        if last.startswith("KeyboardInterrupt"):
            events.append(("kbint", m.start(), last))
        elif "loop" in wrapper and wrapper.index("loop") <= 1:   # raised through LoopConnection.loop
            pre = any(f in wrapper for f in PRE_MARKER_FRAMES)
            events.append(("tb_pre" if pre else "tb_run", m.start(), last))
    if "KeyboardInterrupt" in text and not any(e[0] == "kbint" for e in events):
        i = text.index("KeyboardInterrupt")
        events.append(("kbint", i, "KeyboardInterrupt"))
    events.sort(key=lambda e: e[1])

    calls = []
    for kind, i, msg in events:
        if kind == "marker":
            calls.append({"kind": "run", "pos": i, "ts": ts_at(i), "status": None, "error": ""})
        elif kind == "tb_pre":
            calls.append({"kind": "pre", "pos": i, "ts": ts_at(i), "status": "error", "error": msg})
        else:   # attach to the open executed call before it
            open_run = [c for c in calls if c["kind"] == "run" and c["status"] is None]
            if open_run:
                open_run[-1]["status"] = "interrupted" if kind == "kbint" else "error"
                open_run[-1]["error"] = msg
    for k, c in enumerate(calls):
        end = calls[k + 1]["pos"] if k + 1 < len(calls) else len(text)
        c["seg"] = text[c["pos"]:end]
        if c["status"] is None and re.search(r"^\^C", c["seg"], re.M):
            c["status"] = "interrupted"   # Ctrl-C with no KeyboardInterrupt traceback shown
        if c["status"] is None:
            c["status"] = "ok" if (pr["exit"] is not None or k + 1 < len(calls)) else "abandoned"
        if c["kind"] == "run":
            parse_segment(c)
    return calls


ROW_RE = re.compile(r"^\s*(\d+)/(\d+)\s+(.*\S)\s*$", re.M)
LARGE_RE = re.compile(r"Running (?:all (\d+) queries|the .*?\((\d+)\) queries) on a larger sample\.\.\.")


def _final_row(text):
    """The last progress row of a pass, as (done, total, killed): the one with the most queries
    done. ``killed`` = the per-query-timeout kills of that pass (the table's last column)."""
    rows = []
    for m in ROW_RE.finditer(text):
        last = m.group(3).split()[-1]
        rows.append((int(m.group(1)), int(m.group(2)), int(last) if last.isdigit() else 0))
    return max(rows, key=lambda r: r[0]) if rows else None


def parse_segment(c):
    """N, and the output of the three stages of the call:
    stage 1 = the first batch on the small sample (always runs live, so always shown);
    stage 2 = the rest of the small-sample pass (shown only if the agent answered Y);
    stage 3 = the survivors on the larger sample (shown only if the agent answered Y)."""
    seg = c["seg"]
    n = None
    for pat in (r"\((\d+) of (\d+) queries\)", r"for all (\d+) queries", r"^\s*\d+/(\d+)\s", ):
        m = re.search(pat, seg, re.M)
        if m:
            n = int(m.groups()[-1])
            break
    c["n_printed"] = n
    c["pass_complete"] = bool(re.search(r"for all \d+ queries", seg))
    c["stopped_after_first"] = "Stopping after the first batch" in seg
    m_first = re.search(r"Estimated results for the first batch \((\d+) of \d+ queries\)", seg)
    m_allk = re.search(r"All (\d+) queries in the first sample batch were killed", seg)
    m_all = re.search(r"Estimated results for all \d+ queries", seg)
    m3 = LARGE_RE.search(seg)
    ends1 = [m.start() for m in (m_first, m_allk, m_all) if m]
    s1_end = min(ends1) if ends1 else (m3.start() if m3 else len(seg))
    c["first_n"] = int(m_first.group(1)) if m_first else None
    c["s1_all_killed"] = int(m_allk.group(1)) if m_allk else None
    c["s1_row"] = _final_row(seg[:s1_end])
    c["s2_row"] = _final_row(seg[s1_end:m3.start() if m3 else len(seg)]) if m_first else None
    c["large_n"] = int(m3.group(1) or m3.group(2)) if m3 else 0
    c["s3_row"] = _final_row(seg[m3.end():]) if m3 else None
    # the small-sample discard report = the stage 1 + 2 kills (fallback when the rows are not shown)
    c["sample_killed"] = None
    m = re.search(r"discarded for running longer than [^\n]*:\n[^\n]*?: (\[.*?\])\n(?:\.\.\. and (\d+) more)?", seg, re.S)
    if m and (not m3 or m.start() < m3.start()):
        try:
            c["sample_killed"] = len(ast.literal_eval(m.group(1))) + int(m.group(2) or 0)
        except (ValueError, SyntaxError):
            pass


def stages(c, ev):
    """[(end, killed, hidden, stopped)] for stages 1, 2, 3 of an executed call:
    end = ran to completion; killed = killed by the per-query timeout; hidden = ran (their batch
    finished) but the progress rows with the kill count were never shown (the agent answered N
    after the speculative run had finished), so the end / killed split is unknown; stopped = in a
    batch stopped mid-way (an N answer while it ran speculatively), outcome not logged: each
    either finished, was interrupted, or never started -- an upper bound on what ran."""
    out = []
    # stage 1: sample batch 0
    if ev is not None:
        b0 = ev["sample"][0]
        n1, fin1 = b0["n"], b0["end"] is not None
    else:
        n1 = c["first_n"] or (c["n_printed"] if c["pass_complete"] else (c["s1_row"] or (0,))[0])
        fin1 = c["s1_all_killed"] is not None or (c["s1_row"] is not None and c["s1_row"][0] == n1)
    if c["s1_all_killed"] is not None:
        k1 = c["s1_all_killed"]
    elif c["s1_row"] is not None and c["s1_row"][0] == n1:
        k1 = c["s1_row"][2]
    else:
        k1 = None
    if fin1 and k1 is not None:
        out.append((n1 - k1, k1, 0, 0))
    elif fin1:
        out.append((0, 0, n1, 0))
    elif c["s1_row"] is not None:   # interrupted live (Ctrl-C): the last row shown is what finished
        d, _, k = c["s1_row"]
        out.append((d - k, k, 0, max(n1 - d, 0) if ev is not None else 0))
    else:
        out.append((0, 0, 0, n1))
    # stage 2: the rest of the sample pass
    if ev is not None:
        known2, unk2 = _finished(ev["sample"][1:])
    elif c["first_n"] is not None and c["pass_complete"]:
        known2, unk2 = c["n_printed"] - c["first_n"], 0
    else:
        known2, unk2 = 0, 0   # no events log: a speculative rest pass is not visible
    k2 = None
    if known2 == 0:
        k2 = 0
    elif c["s2_row"] is not None and c["s2_row"][0] == n1 + known2:
        k2 = c["s2_row"][2]
    elif c["sample_killed"] is not None and k1 is not None:
        k2 = c["sample_killed"] - k1
    out.append((known2 - k2, k2, 0, unk2) if k2 is not None else (0, 0, known2, unk2))
    # stage 3: the survivors on the larger sample
    if ev is not None:
        known3, unk3 = _finished(ev["large"])
    elif c["large_n"]:
        fin = c["s3_row"] is not None and c["s3_row"][0] == c["large_n"]
        known3, unk3 = (c["large_n"], 0) if fin else (0, c["large_n"])
    else:
        known3, unk3 = 0, 0
    k3 = None
    if known3 == 0:
        k3 = 0
    elif c["s3_row"] is not None and c["s3_row"][0] == known3:
        k3 = c["s3_row"][2]
    out.append((known3 - k3, k3, 0, unk3) if k3 is not None else (0, 0, known3, unk3))
    return out


# ── 3. queries actually run, from duckloop_events.jsonl ─────────────────────
def event_loops(path):
    loops = {}
    for line in open(path):
        e = json.loads(line)
        lid = e.get("loop_id")
        if e["event"] == "loop_start":
            loops[lid] = {"start": e["wall"], "batches": [], "large": []}
        elif e["event"] in ("batch_start", "batch_end") and e.get("kind") in ("sample", "large") and lid in loops:
            b = loops[lid]["batches" if e["kind"] == "sample" else "large"]
            if e["event"] == "batch_start":
                b.append({"idx": e["batch_index"], "n": e["n_parts"], "end": None})
            else:
                for x in reversed(b):
                    if x["idx"] == e["batch_index"] and x["end"] is None:
                        x["end"] = "stopped" if e.get("stopped") else "done"
                        break
    out = []
    for lid, L in sorted(loops.items(), key=lambda kv: kv[1]["start"]):
        if not L["batches"]:
            continue   # failed before running anything (e.g. prefix error)
        out.append({"loop_id": lid, "start": L["start"], "sample": L["batches"], "large": L["large"]})
    return out


def _finished(batches):
    """(queries whose batch finished, queries whose batch did not). A stopped batch that was
    resumed counts the part the resume did not re-run; a batch stopped for good (an N answer
    while it ran speculatively) or never ended has an unknown outcome."""
    done, unknown = 0, 0
    for k, b in enumerate(batches):
        if b["end"] == "done":
            done += b["n"]
        else:
            later = [x for x in batches[k + 1:] if x["idx"] == b["idx"]]
            if b["end"] == "stopped" and later:
                done += b["n"] - later[0]["n"]   # resumed: the rest re-ran later
            else:
                unknown += b["n"]
    return done, unknown


def match_events(calls_flat, evs):
    """Greedy, in time order: each executed call takes the earliest unused event loop that
    started inside its process window."""
    used = set()
    for c in calls_flat:
        if c["kind"] != "run":
            continue
        cand = [k for k, e in enumerate(evs) if k not in used
                and c["proc"]["t0"] - 5 <= e["start"] <= c["ts"] + 5]
        if cand:
            used.add(cand[0])
            c["ev"] = evs[cand[0]]
    return [e for k, e in enumerate(evs) if k not in used]


# ── 4. mock re-evaluation of N ───────────────────────────────────────────────
MOCK_SRC = r'''
import json, os, sys, importlib.util
_spec = importlib.util.spec_from_file_location("_trial_render", os.environ["MOCK_RENDER"])
_r = importlib.util.module_from_spec(_spec); _spec.loader.exec_module(_r)
_used = [False]   # set once the program reads any (mock) query result

class R:
    "A permissive stand-in for a query result; any use of it is recorded."
    def _u(self): _used[0] = True; return R()
    def __getattr__(self, k): _used[0] = True; return R()
    def __call__(self, *a, **k): return self._u()
    def __iter__(self): _used[0] = True; return iter(())
    def __len__(self): _used[0] = True; return 0
    def __getitem__(self, k): return self._u()
    def __bool__(self): _used[0] = True; return False
    def __str__(self): return ""
    def __format__(self, spec): return ""
    def __enter__(self): return self
    def __exit__(self, *a): return False

class Con:
    def loop(self, template, *, prefix="", where=None, distinct=False, top_k=None, top_p=None,
             order_by=None, **kwargs):
        rec = {"dep": _used[0]}
        try:
            out = _r._render_parts(template, where=where, distinct=distinct, **kwargs)
            rec["n"] = len(out[0])
        except Exception as e:
            rec["err"] = f"{type(e).__name__}: {e}"[:200]
        with open(os.environ["MOCK_OUT"], "a") as f:
            f.write(json.dumps(rec) + "\n")
        if "err" in rec:
            raise RuntimeError(rec["err"])
        return R()
    def execute(self, *a, **k): return R()
    def cursor(self, *a, **k): return self
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def __getattr__(self, k): return lambda *a, **kw: R()

def connect(*a, **k): return Con()
'''


def _heredocs(cmd):
    """Replace heredoc bodies by placeholders. Returns (cmd_without_bodies, [bodies])."""
    lines, out, bodies, pending = cmd.split("\n"), [], [], []
    i = 0
    while i < len(lines):
        line = lines[i]
        tags = re.findall(r"<<-?\s*(['\"]?)([A-Za-z_]\w*)\1", line)
        for _, tag in tags:
            pending.append(tag)
        line = re.sub(r"<<-?\s*(['\"]?)([A-Za-z_]\w*)\1", lambda m: f" __HEREDOC_{len(bodies) + [t for _, t in tags].index(m.group(2))}__ ", line)
        out.append(line)
        i += 1
        for tag in pending:
            body = []
            while i < len(lines) and lines[i].strip() != tag:
                body.append(lines[i])
                i += 1
            i += 1
            bodies.append("\n".join(body) + "\n")
        pending = []
    return "\n".join(out), bodies


def _apply_patch(vfs, patch, wd, base=None):
    lines = patch.split("\n")
    i = 0
    while i < len(lines):
        ln = lines[i]
        m = re.match(r"\*\*\* (Add|Update|Delete) File: (.+)", ln)
        if not m:
            i += 1
            continue
        op, fn = m.group(1), _norm(m.group(2).strip(), wd)
        i += 1
        if op == "Delete":
            vfs.pop(fn, None)
            continue
        body = []
        while i < len(lines) and not re.match(r"\*\*\* (Add|Update|Delete) File: |\*\*\* End Patch", lines[i]):
            body.append(lines[i])
            i += 1
        if op == "Add":
            vfs[fn] = "\n".join(l[1:] if l.startswith("+") else l for l in body).rstrip("\n") + "\n"
            continue
        move = None
        if body and body[0].startswith("*** Move to: "):
            move = _norm(body.pop(0)[len("*** Move to: "):].strip(), wd)
        cur = vfs.get(fn)
        if fn not in vfs and base and os.path.isfile(os.path.join(base, fn)):
            cur = open(os.path.join(base, fn)).read()
        if cur is None:
            vfs[fn] = None   # unknown base
            continue
        cl, at = cur.split("\n"), 0
        hunks, h = [], []
        for l in body:
            if l.startswith("@@") or l == "*** End of File":
                if h:
                    hunks.append(h)
                h = []
            else:
                h.append(l)
        if h:
            hunks.append(h)
        ok = True
        for h in hunks:
            old = [l[1:] for l in h if l[:1] in (" ", "-") or l == ""]
            new = [l[1:] for l in h if l[:1] in (" ", "+") or l == ""]
            while old and old[-1] == "" and new and new[-1] == "":
                old.pop(); new.pop()
            found = next((k for k in range(at, len(cl) - len(old) + 1) if cl[k:k + len(old)] == old), None)
            if found is None:
                found = next((k for k in range(0, len(cl) - len(old) + 1)
                              if [x.rstrip() for x in cl[k:k + len(old)]] == [x.rstrip() for x in old]), None)
            if found is None:
                ok = False
                break
            cl[found:found + len(old)] = new
            at = found + len(new)
        vfs[fn] = "\n".join(cl) if ok else None
        if move:
            vfs[move] = vfs.pop(fn)


def _norm(path, wd):
    path = path.strip().strip("'\"")
    if os.path.isabs(path) and wd and path.startswith(wd.rstrip("/") + "/"):
        path = path[len(wd.rstrip("/")) + 1:]
    return os.path.normpath(path)


PY_RE = re.compile(r"^(?:python3?|python3\.\d+)$")


_CLI_ARG_FLAGS = {"duckdb": {"-separator", "-nullvalue", "-newline", "-init"},
                  "psql": {"-d", "-U", "-h", "-p", "-v", "-P", "-o", "-F", "-R", "-T", "-L", "--set",
                           "--dbname", "--username", "--host", "--port", "--pset", "--variable"}}


def _cli_items(sc, heredoc, wd):
    """The SQL a ``duckdb`` / ``psql`` command line runs: [("sql", text) | ("file", path)]."""
    tool, items, args, k = os.path.basename(sc[0]), [], sc[1:], 0
    positional = []
    while k < len(args):
        a = args[k]
        if a in ("-c", "--command", "-cmd") and k + 1 < len(args):
            items.append(("sql", args[k + 1])); k += 2; continue
        if a.startswith("--command="):
            items.append(("sql", a.split("=", 1)[1])); k += 1; continue
        if a in ("-f", "--file") and k + 1 < len(args):
            items.append(("file", _norm(args[k + 1], wd))); k += 2; continue
        if a == "<" and k + 1 < len(args):
            if not re.fullmatch(r"__HEREDOC_\d+__", args[k + 1]):
                items.append(("file", _norm(args[k + 1], wd)))
            k += 2; continue
        if a in _CLI_ARG_FLAGS[tool]:
            k += 2; continue
        if a.startswith("-") or re.fullmatch(r"__HEREDOC_\d+__", a) or a in (">", ">>", "2>", "2>&1"):
            k += 1 + (a in (">", ">>", "2>")); continue
        positional.append(a); k += 1
    if tool == "duckdb" and len(positional) > 1:   # duckdb DB "SQL"
        items += [("sql", t) for t in positional[1:]]
    if heredoc is not None:
        items.append(("sql", heredoc))
    return items


def programs(cmd, wd):
    """The file writes and Python programs of cmd, in order: [(label, payload)] with label
    __write__ / __patch__ / __cp__, or the program label ('-c', 'heredoc', or the .py path)
    with its source (``"__FILE__"`` = read the .py file when it runs)."""
    flat, bodies = _heredocs(cmd)
    lex = shlex.shlex(flat, posix=True, punctuation_chars=";&|<>()\n")
    lex.whitespace = " \t\r"   # a newline separates commands (it stays inside quotes)
    lex.whitespace_split = True
    try:
        toks = list(lex)
    except ValueError:
        return [("unparsed", None)] if re.search(r"\bpython", cmd) else []
    simple, cur = [], []
    for t in toks:
        if t and set(t) <= set(";&|()\n"):
            if cur:
                simple.append(cur)
            cur = []
        else:
            cur.append(t)
    if cur:
        simple.append(cur)

    def hd(tok):
        m = re.fullmatch(r"__HEREDOC_(\d+)__", tok)
        return bodies[int(m.group(1))] if m else None

    progs = []
    for sc in simple:
        while sc and (re.fullmatch(r"\w+=.*", sc[0]) or sc[0] in ("env", "exec", "time", "nohup")):
            sc = sc[1:]
        if sc and sc[0] == "timeout":
            sc = sc[2:] if len(sc) > 2 else []
        if not sc:
            continue
        h = next((hd(t) for t in sc if hd(t) is not None), None)
        if sc[0] in ("cat", "tee") and h is not None:
            tgt = None
            if sc[0] == "tee":
                tgt = next((t for t in sc[1:] if not t.startswith("-") and hd(t) is None and t not in (">", "<")), None)
            else:
                for k, t in enumerate(sc):
                    if t in (">", ">>") and k + 1 < len(sc):
                        tgt, append = sc[k + 1], t == ">>"
            if tgt:
                progs.append(("__append__" if sc[0] == "cat" and append else "__write__", (_norm(tgt, wd), h)))
            continue
        if sc[0] in ("printf", "echo") and any(t in (">", ">>") for t in sc):
            k = next(k for k, t in enumerate(sc) if t in (">", ">>"))
            if k + 1 < len(sc):
                progs.append(("__shell_out__", (sc[:k], _norm(sc[k + 1], wd), sc[k] == ">>")))
            continue
        if sc[0] == "apply_patch" and h is not None:
            progs.append(("__patch__", h))
            continue
        if sc[0] == "cp" and len(sc) >= 3:
            src, dst = _norm(sc[-2], wd), _norm(sc[-1], wd)
            progs.append(("__cp__", (src, dst)))   # done in order with the programs
            continue
        if sc[0] in ("sed", "awk") and any(t in (">", ">>") for t in sc) and h is None:
            k = next(k for k, t in enumerate(sc) if t in (">", ">>"))
            if k + 1 < len(sc):   # sed 's/a/b/' x.py > y.py: run in the sandbox, stdout to the target
                progs.append(("__shell_out__", (sc[:k], _norm(sc[k + 1], wd), sc[k] == ">>")))
            continue
        if sc[0] in ("sed", "perl") and any(re.fullmatch(r"-\w*i\w*", t) for t in sc[1:4]):
            progs.append(("__edit__", (sc, _norm(sc[-1], wd))))   # in-place edit: replayed in the sandbox
            continue
        if os.path.basename(sc[0]) in ("duckdb", "psql"):
            progs.append(("__cli__", (os.path.basename(sc[0]), _cli_items(sc, h, wd))))
            continue
        if not PY_RE.match(os.path.basename(sc[0])):
            continue
        args = sc[1:]
        while args and args[0] in ("-u", "-B", "-X", "-W") or (args and re.fullmatch(r"-[uBO]+", args[0])):
            args = args[1:]
        if not args:
            continue
        if args[0] == "-c" and len(args) > 1:
            progs.append(("-c", args[1], args[2:]))
        elif args[0] == "-m":
            continue
        elif args[0] == "-" or hd(args[0]) is not None or (h is not None and "<" in sc):
            progs.append(("heredoc", h))
        elif args[0].endswith(".py"):
            progs.append((_norm(args[0], wd), "__FILE__", [a for a in args[1:] if hd(a) is None]))
    return progs


def mock_run(trial, procs, mock_src=MOCK_SRC, base=None, env_for=None, on_cli=None, sql_seen=None, transform=None,
             fake_files=None, box_hook=None, run_prog=None, out_hook=None):
    """Replay the trace's file operations and re-run every Python program against mock DB modules.
    Returns ({process ordinal: [record]}, {process ordinal: note}); a process's list is None when
    no program could be rebuilt. Each record is one line the mock wrote, tagged with the index of
    the program in its process (``prog``).

    mock_src: source of the fake ``duckdb`` / ``psycopg`` / ``psycopg2`` modules (default: the
      con.loop counter). base: the directory the programs ran in (default ``<trial>/work``).
    env_for(pr, k, label): extra environment for program k of process pr.
    on_cli(pr, k, tool, items, read): records for a ``duckdb`` / ``psql`` CLI command; items are
      ("sql", text) / ("file", path), read(path) returns a file's content at that point.
    sql_seen: a set that receives the content of every .sql file seen.
    transform(src): rewrites a program's source before it is re-run.
    fake_files: {relative path: source} written to the PYTHONPATH dir instead of the mock modules.
    box_hook(box): called once the sandbox is built (e.g. to place a database in it).
    run_prog(pr, k, label, argv, cwd, env) -> (returncode, stderr, note): runs one program instead
      of the default (MOCK_TIMEOUT_S) run; it may return returncode None to skip the rest of the process.
    out_hook(pr, k, label, rc): called after each program."""
    render = os.path.join(trial, "duckloop", "_render.py")
    if not os.path.exists(render):
        render = os.path.join(trial, "pgloop", "_render.py")
    results, notes = {}, {}
    with tempfile.TemporaryDirectory() as tmp:
        fake = os.path.join(tmp, "fake")
        files = fake_files or {f"{mod}/__init__.py": mock_src for mod in ("duckdb", "psycopg", "psycopg2")}
        for fn, content in files.items():
            os.makedirs(os.path.dirname(os.path.join(fake, fn)), exist_ok=True)
            open(os.path.join(fake, fn), "w").write(content)
        box = os.path.join(tmp, "box")
        work = base or os.path.join(trial, "work")
        shutil.copytree(work, box, ignore=lambda d, names: [n for n in names if n.endswith((".duckdb", ".wal", ".jsonl", ".html"))
                        or os.path.isdir(os.path.join(d, n)) and n.startswith(".")])
        if box_hook is not None:
            box_hook(box)
        vfs = {}

        def read(fn):
            if fn in vfs:
                return vfs[fn]
            if os.path.isabs(fn) or fn.startswith(".."):
                return None
            f = os.path.join(box, fn)
            return open(f).read() if os.path.isfile(f) else None
        for pr in procs:
            progs = programs(pr["cmd"], pr["workdir"])
            recs, ok = [], True
            for k, item in enumerate(progs):
                label, src = item[0], item[1]
                argv = item[2] if len(item) > 2 else []
                if label == "__cli__":
                    if on_cli is not None:
                        recs += [dict(r, prog=k) for r in on_cli(pr, k, src[0], src[1], read)]
                    continue
                if label == "__write__":
                    vfs[src[0]] = src[1]
                    continue
                if label == "__append__":
                    base = vfs.get(src[0])
                    if src[0] not in vfs and os.path.isfile(os.path.join(box, src[0])):
                        base = open(os.path.join(box, src[0])).read()
                    vfs[src[0]] = None if (src[0] in vfs and base is None) else (base or "") + src[1]
                    continue
                if label == "__shell_out__":
                    toks, fn, append = src
                    for vf, content in vfs.items():   # the inputs as the trace left them
                        if content is not None and not vf.startswith("..") and not os.path.isabs(vf):
                            os.makedirs(os.path.dirname(os.path.join(box, vf)) or box, exist_ok=True)
                            open(os.path.join(box, vf), "w").write(content)
                    try:
                        text = subprocess.run(toks, cwd=box, stdin=subprocess.DEVNULL, capture_output=True,
                                              text=True, timeout=10).stdout
                    except (OSError, subprocess.TimeoutExpired):
                        text = None
                    if append:
                        base = vfs[fn] if fn in vfs else (open(os.path.join(box, fn)).read()
                                                          if os.path.isfile(os.path.join(box, fn)) else "")
                        vfs[fn] = None if base is None or text is None else base + text
                    else:
                        vfs[fn] = text
                    continue
                if label == "__edit__":
                    toks, fn = src
                    if os.path.isabs(fn) or fn.startswith(".."):   # outside the sandbox: not replayed
                        vfs[fn] = None
                        continue
                    f = os.path.join(box, fn)
                    if vfs.get(fn) is not None:
                        os.makedirs(os.path.dirname(f) or box, exist_ok=True)
                        open(f, "w").write(vfs[fn])
                    try:
                        ok_edit = (vfs.get(fn) is not None or fn not in vfs) and os.path.isfile(f) and subprocess.run(
                            toks, cwd=box, stdin=subprocess.DEVNULL, capture_output=True, timeout=10).returncode == 0
                    except (OSError, subprocess.TimeoutExpired):
                        ok_edit = False
                    vfs[fn] = open(f).read() if ok_edit else None
                    continue
                if label == "__patch__":
                    # `apply_patch` works only as a command of its own (the agent harness runs it); inside a
                    # longer shell command the shell has no such program and nothing is patched
                    if "apply_patch: command not found" not in "".join(b for _, b in pr["chunks"]):
                        _apply_patch(vfs, src, pr["workdir"], box)
                    continue
                if label == "__cp__":
                    a, b = src
                    if a in vfs:
                        vfs[b] = vfs[a]
                    elif not os.path.isabs(a) and os.path.isfile(os.path.join(box, a)):
                        vfs[b] = open(os.path.join(box, a)).read()
                    continue
                if src == "__FILE__":
                    if label in vfs:
                        src = vfs[label]
                    else:   # never written in the trace: the copy in the trial's work/ dir
                        final = os.path.join(work, label)
                        src = open(final).read() if os.path.exists(final) else None
                if src is None:
                    ok = False
                    notes[pr["ordinal"]] = f"source of {label} not rebuilt"
                    break
                for fn, content in vfs.items():   # files the program may read (never outside the sandbox)
                    if (content is not None and fn.endswith((".sql", ".py", ".txt", ".json"))
                            and not fn.startswith("..") and not os.path.isabs(fn)):
                        dst = os.path.join(box, fn)
                        os.makedirs(os.path.dirname(dst) or box, exist_ok=True)
                        open(dst, "w").write(content)
                prog = os.path.join(box, "__mock_prog__.py")
                open(prog, "w").write(transform(src) if transform else src)
                out = os.path.join(tmp, "out.jsonl")
                open(out, "w").close()
                env = dict(os.environ, PYTHONPATH=fake, MOCK_RENDER=render, MOCK_OUT=out, MOCK_PROG=prog,
                           **(env_for(pr, k, label) if env_for else {}))
                t_before = time.time() - 1
                rc = 0
                if run_prog is not None:
                    rc, err, note = run_prog(pr, k, label, [sys.executable, prog, *argv], box, env)
                    if note:
                        notes[pr["ordinal"]] = note
                else:
                    try:
                        cp = subprocess.run([sys.executable, prog, *argv], cwd=box, env=env, stdin=subprocess.DEVNULL,
                                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
                                            timeout=MOCK_TIMEOUT_S)
                        if cp.returncode:
                            last = (cp.stderr.strip().splitlines() or [""])[-1]
                            notes[pr["ordinal"]] = f"mock run of {label} failed: {last[:120]}"
                    except subprocess.TimeoutExpired:
                        notes[pr["ordinal"]] = f"mock run of {label} timed out"
                recs += [dict(json.loads(l), prog=k) for l in open(out) if l.strip()]
                if out_hook is not None:
                    out_hook(pr, k, label, rc)
                # files the program edited (e.g. a template splice into a sweep script)
                for dp, _, fns in os.walk(box):
                    for fn in fns:
                        f = os.path.join(dp, fn)
                        if (fn.endswith((".py", ".sql")) and fn != "__mock_prog__.py"
                                and os.path.getmtime(f) > t_before and os.path.getsize(f) < 1 << 20):
                            vfs[os.path.relpath(f, box)] = open(f).read()
                if rc is None:   # run_prog: the rest of this process never ran
                    break
            results[pr["ordinal"]] = recs if (ok or recs) else None
            if sql_seen is not None:
                sql_seen.update(v for f, v in vfs.items() if v and f.endswith(".sql"))
    return results, notes


# ── driver ───────────────────────────────────────────────────────────────────
def verdicts(engine):
    out = {}
    for line in open(os.path.join(RM, engine, "sf10", "verdicts.tsv")):
        if line.strip() and not line.startswith("#"):
            f = line.split("\t")
            out[f[0]] = f[1].strip()
    return out


def analyze(trial):
    procs = processes(os.path.join(trial, "raw_trace.jsonl"))
    calls = []
    for pr in procs:
        for c in loop_calls(pr):
            c["proc"] = pr
            calls.append(c)
    calls.sort(key=lambda c: (c["ts"], c["proc"]["ordinal"], c["pos"]))
    ev_path = os.path.join(trial, "duckloop_events.jsonl")
    has_events = os.path.exists(ev_path)
    unobserved = match_events(calls, event_loops(ev_path)) if has_events else []
    mocks, notes = mock_run(trial, procs)

    # align mock records with the calls of each process, in order
    by_proc = {}
    for c in calls:
        by_proc.setdefault(c["proc"]["ordinal"], []).append(c)
    for ordn, cs in by_proc.items():
        cs.sort(key=lambda c: c["pos"])
        recs = mocks.get(ordn)
        for k, c in enumerate(cs):
            r = recs[k] if recs is not None and k < len(recs) else None
            c["n_mock"] = r.get("n") if r else None
            c["mock_dep"] = bool(r and r.get("dep"))
            c["mock_err"] = r.get("err", "") if r else ""
            c["check_note"] = "" if r else notes.get(ordn, "no con.loop reached in the mock run")

    rows = []
    for k, c in enumerate(calls):
        ev = c.get("ev")
        n = c.get("n_printed")
        st = stages(c, ev) if c["kind"] == "run" else [(0, 0, 0, 0)] * 3
        if c["kind"] == "pre" and c["mock_err"]:
            check = "match"   # both the real call and the mock raised before running anything
        elif c["n_mock"] is None:
            check = "unverified"
        elif n is None:
            check = "mock-only"
        else:
            check = "match" if c["n_mock"] == n else ("depends-on-results" if c["mock_dep"] else "mismatch")
        row = {
            "call": k + 1, "proc": c["proc"]["ordinal"], "kind": c["kind"], "status": c["status"],
            "error": c["error"][:100], "n_printed": n, "n_mock": c["n_mock"], "check": check,
            "issued": (n if n is not None else (c["n_mock"] or 0)) if c["status"] != "error" else 0,
        }
        for i, (e, kl, h, sp) in enumerate(st, 1):
            row.update({f"s{i}_end": e, f"s{i}_killed": kl, f"s{i}_hidden": h, f"s{i}_stopped": sp})
        row.update({"pass_complete": c.get("pass_complete", False),
                    "stopped_after_first": c.get("stopped_after_first", False),
                    "matched_event": ev is not None, "check_note": c["check_note"]})
        rows.append(row)
    return rows, unobserved


def main():
    trials = sorted(glob.glob(os.path.join(RM, "*", "sf10", "*", "*duckloop*")))
    V = {e: verdicts(e) for e in ENGINE_NAME}
    per_trial, all_rows = [], []
    for trial_dir in trials:
        engine, _, task, name = trial_dir.split(os.sep)[-4:]
        run = next(int(m.group(1)) for f in os.listdir(trial_dir) if (m := re.search(r"_run(\d+)\.jsonl$", f)))
        rows, unobs = analyze(trial_dir)
        for r in rows:
            all_rows.append(dict(engine=ENGINE_NAME[engine], task=TASK_SHORT[task], run=run, **r))
        ok = [r for r in rows if r["status"] != "error"]   # successfully launched: no error raised
        t = {"engine": ENGINE_NAME[engine], "task": TASK_SHORT[task], "run": run,
             "verdict": V[engine].get(name, "?"), "calls": len(ok), "issued": sum(r["issued"] for r in ok),
             "events": os.path.exists(os.path.join(trial_dir, "duckloop_events.jsonl"))}
        for key in [f"s{i}_{x}" for i in (1, 2, 3) for x in ("end", "killed", "hidden", "stopped")]:
            t[key] = sum(r[key] for r in ok)
        per_trial.append(t)
        print(f"{engine:4} {task[:14]:14} run{run:<2} calls={len(ok):2} issued={t['issued']:6} "
              + " ".join(f"s{i}={t[f's{i}_end']}/{t[f's{i}_killed']}/h{t[f's{i}_hidden']}/s{t[f's{i}_stopped']}" for i in (1, 2, 3))
              + f" unobserved={len(unobs)}", flush=True)

    cols = ["engine", "task", "run", "call", "proc", "kind", "status", "error", "n_printed", "n_mock", "check",
            "issued", *[f"s{i}_{x}" for i in (1, 2, 3) for x in ("end", "killed", "hidden", "stopped")], "pass_complete", "stopped_after_first", "matched_event",
            "check_note"]
    with open(os.path.join(RM, "loop_query_counts_loops.tsv"), "w") as f:
        f.write("\t".join(cols) + "\n")
        for r in all_rows:
            f.write("\t".join("" if r[c] is None else str(r[c]) for c in cols) + "\n")
    write_md(per_trial)


def write_md(per_trial):
    def cell(t, i, fmt="{:,}"):
        e, k, h, sp = (t[f"s{i}_{x}"] for x in ("end", "killed", "hidden", "stopped"))
        f = fmt.format
        return (f(e + k + h) + f" ({f(e)} / {f(k)}" + (f" / {f(h)}?" if h else "") + ")"
                + (f" + ≤{f(sp)}" if sp else ""))

    L = ["# sf10 loop trials: con.loop queries specified and run", "",
         "One row per loop trial in `results_main/{duck,pg}/sf10/` (the loop runs of `sf10_main_summary.md`), "
         "summed over the trial's **successfully launched** `con.loop` calls (calls that did not raise an error; "
         "a call that errored is left out entirely). Generated by `analysis/count_loop_queries.py`; one row per "
         "call (errored ones included) in `loop_query_counts_loops.tsv`.", "",
         "- **calls**: successfully launched `con.loop` calls.",
         "- **issued**: queries specified, Σ N, N = the rendered queries of a call (Cartesian product of the "
         "loop-variable lists, filtered by `where` / `distinct`), as printed by the wrapper.",
         "- **stage 1 / 2 / 3**: queries the database truly ran, as `run (ran to end / killed)`; run = ran to end "
         "+ killed by the per-query timeout.",
         "  - stage 1: the first batch on the small sample;",
         "  - stage 2: the rest of the small-sample pass (it may run speculatively before the agent answers, "
         "and still counts if the agent then answers N);",
         "  - stage 3: the surviving queries (`top_k` / `top_p`, or all) on the larger sample.",
         "  - `run (end / killed / h?)`: h more queries ran (their batch finished) but the kill count was never "
         "shown, because the agent answered N after the speculative run had already finished; they are in run, "
         "split unknown.",
         "  - `+ ≤s`: s queries were in a batch stopped mid-way (the agent answered N while it ran "
         "speculatively); the log records only that it was stopped, so each either finished, was interrupted, or "
         "never started. Not in run; an upper bound on the extra.",
         "- Sources: queries per batch from `duckloop_events.jsonl`; kills from the `killed` column of each "
         "stage's last progress row (fallback: the small-sample discard report). Trials marked `*` have no "
         "events log: counts come from the printed output only, so a speculative stage 2 / 3 after an N answer "
         "is not visible and not counted.", "",
         "| engine | task | run | verdict | calls | issued | stage 1 | stage 2 | stage 3 |",
         "|---|---|---|---|---|---|---|---|---|"]
    for t in per_trial:
        L.append(f"| {t['engine']} | {t['task']} | {t['run']}{'' if t['events'] else ' *'} | {t['verdict']} "
                 f"| {t['calls']} | {t['issued']:,} | {cell(t, 1)} | {cell(t, 2)} | {cell(t, 3)} |")
    L += ["", "## Mean per trial", "", "| engine | task | trials | calls | issued | stage 1 | stage 2 | stage 3 |",
          "|---|---|---|---|---|---|---|---|"]
    groups = {}
    for t in per_trial:
        groups.setdefault((t["engine"], t["task"]), []).append(t)
    for (e, k), ts in groups.items():
        m = {key: sum(t[key] for t in ts) / len(ts) for key in ts[0] if isinstance(ts[0][key], int) and key != "run"}

        L.append(f"| {e} | {k} | {len(ts)} | {m['calls']:.1f} | {m['issued']:,.0f} | "
                 + " | ".join(cell(m, i, "{:,.0f}") for i in (1, 2, 3)) + " |")
    L += ["", "## Probes and queries per (task, db, agent setup)", "",
          "Averaged across each setting's runs. Agent setup = loop (the loop trials of `results_main/`; vanilla "
          "trials have no `con.loop`).", "",
          "- **#Probes**: successful `con.loop` calls (calls that did not raise an error).",
          "- **#Issued queries**: queries specified by those calls (Σ N).",
          "- **#Runned queries**: queries that were ever run on the database in the small-sample pass "
          "(stage 1 + stage 2), whether they ran to end or were killed by the timeout. Lower than issued when "
          "stage 2 did not run (the agent answered N after the first batch) or was stopped mid-way.",
          "- **killed (share)**: of #Runned, queries killed by the per-query timeout (stage 1 / stage 2), and their "
          "share of #Runned.",
          "- **split unknown**: of #Runned, queries whose batch finished but whose kill count was never shown "
          "(the agent answered N after the speculative run had finished); the killed share excludes them.",
          "- **+ stopped (≤)**: queries in small-sample batches stopped mid-way, outcome not logged; not in "
          "#Runned, an upper bound on what it may miss.", "",
          "| task | db | agent setup | runs | #Probes | #Issued queries | #Runned queries | killed (stage 1 / 2) "
          "| killed share | split unknown | + stopped (≤) |",
          "|---|---|---|---|---|---|---|---|---|---|---|"]
    order = {k: i for i, k in enumerate(TASK_SHORT.values())}
    for (e, k), ts in sorted(groups.items(), key=lambda kv: (order[kv[0][1]], kv[0][0])):
        n = len(ts)
        runned = sum(t[f"s{i}_{x}"] for t in ts for i in (1, 2) for x in ("end", "killed", "hidden")) / n
        stopped = sum(t[f"s{i}_stopped"] for t in ts for i in (1, 2)) / n
        k1, k2 = (sum(t[f"s{i}_killed"] for t in ts) / n for i in (1, 2))
        hid = sum(t[f"s{i}_hidden"] for t in ts for i in (1, 2)) / n
        share = f"{100 * (k1 + k2) / runned:.1f}%" if runned else ""
        L.append(f"| {k} | {e} | loop | {n} | {sum(t['calls'] for t in ts) / n:.1f} "
                 f"| {sum(t['issued'] for t in ts) / n:,.0f} | {runned:,.0f} | {k1 + k2:,.1f} ({k1:.1f} / {k2:.1f}) "
                 f"| {share} | {f'{hid:,.0f}' if hid else ''} | {f'{stopped:,.0f}' if stopped else ''} |")
    open(os.path.join(RM, "loop_query_counts.md"), "w").write("\n".join(L) + "\n")


if __name__ == "__main__":
    main()
