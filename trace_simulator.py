#!/usr/bin/env python3
"""Trace simulator for duckloop wrap_pool / wrap_pool_pertable trials.

Goal
----
Given a real trial's ``raw_trace.jsonl`` (codex *rollout* format), produce a
COUNTERFACTUAL trace in which the agent's decisions are held IDENTICAL but the
duckloop tool executions are re-run against an *updated* duckloop overlay. This
lets us estimate the end-to-end / tool latency of a duckloop change WITHOUT
re-running the LLM.

The trace is a list of cards (see ``parse_trace.py``). Each card is a rollout
entry; its duration is the interval from the previous entry to itself. Cards:

  * llm   — reasoning / agent_message / function_call / token_count
  * tool  — function_call_output (a shell / write_stdin result)
  * user  — the initial task prompt
  * meta  — session_meta / turn_context / task_started|complete

The codex harness is SESSION-based: ``exec_command`` starts a process with a
``yield_time_ms`` budget; if the process has not exited when the budget elapses
the call yields ``"Process running with session ID N"`` and the agent drives it
with ``write_stdin`` — either ``chars=""`` (keep waiting = a *poll*) or
``chars="y\\n"/"n\\n"`` (answer duckloop's proceed prompt = a *decision*). Under
wrap_pool EVERY duckdb query is intercepted: it runs on the up-front sample,
prints ``"Estimated query results (estimated on a sample)"`` and blocks on a
proceed prompt before optionally running the full pass.

Stage 1 (this file, growing): parse + segment + classify. Run

    python trace_simulator.py inspect <raw_trace.jsonl>

to see the reconstructed logical processes and per-card classification.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional


# ── rollout record helpers ───────────────────────────────────────────────────

def load_records(jsonl_path: str | Path) -> list[dict]:
    recs = []
    with open(jsonl_path) as f:
        for ln in f:
            ln = ln.strip()
            if ln:
                recs.append(json.loads(ln))
    return recs


def _rtype(r: dict) -> str:
    p = r.get("payload") or {}
    pt = p.get("type")
    return f"{r.get('type')}/{pt}" if pt else str(r.get("type"))


def _is_fc(r: dict) -> bool:
    return (r.get("type") == "response_item"
            and (r.get("payload") or {}).get("type") == "function_call")


def _is_fco(r: dict) -> bool:
    return (r.get("type") == "response_item"
            and (r.get("payload") or {}).get("type") == "function_call_output")


def _fc_name(r: dict) -> str:
    return (r.get("payload") or {}).get("name", "")


def _fc_args(r: dict) -> dict:
    raw = (r.get("payload") or {}).get("arguments") or "{}"
    try:
        return json.loads(raw)
    except Exception:
        return {}


def _fco_output(r: dict) -> str:
    out = (r.get("payload") or {}).get("output", "")
    return out if isinstance(out, str) else json.dumps(out)


_RE_RUNNING = re.compile(r"Process running with session ID (\d+)")
_RE_EXITED = re.compile(r"Process exited with code (-?\d+)")
_RE_WALL = re.compile(r"Wall time:\s*([\d.]+)\s*seconds")


def parse_fco(out: str) -> dict:
    """Structured view of a function_call_output body."""
    running = _RE_RUNNING.search(out)
    exited = _RE_EXITED.search(out)
    wall = _RE_WALL.search(out)
    return {
        "session_id": int(running.group(1)) if running else None,
        "exit_code": int(exited.group(1)) if exited else None,
        "wall_s": float(wall.group(1)) if wall else None,
        "running": running is not None,
        "exited": exited is not None,
        "has_estimate": "Estimated query results (estimated on a sample)" in out,
        "has_proceed": ("Proceed to " in out) or ("Proceed with the rest" in out),
        "not_proceeding": "Not proceeding to" in out,
    }


# ── logical model ────────────────────────────────────────────────────────────

@dataclass
class Card:
    """One tool card = one function_call + its function_call_output pair.

    ``idx_call`` / ``idx_out`` are indices into the raw records list. ``kind``
    is the tool name (exec_command / write_stdin / update_plan / ...).
    ``ctype`` is the CLASSIFICATION derived from this card + the next step:
      completed  — process exited during this card
      poll       — write_stdin(chars="") while process still running
      decision   — write_stdin(chars="y|n...") answering a proceed prompt
      running    — exec/write_stdin that yielded "Process running" (waited on)
      meta       — instant non-shell tool (update_plan, ...)
    """
    idx_call: int
    idx_out: int
    kind: str
    args: dict
    out: str
    parsed: dict
    ctype: str = ""
    session_id: Optional[int] = None
    chars: Optional[str] = None
    yield_ms: Optional[int] = None


@dataclass
class Process:
    """A logical shell process: an exec_command and every write_stdin that
    drives the same session, in order. Non-shell instant tools (update_plan)
    are represented as a single-card Process with ``is_shell=False``."""
    cards: list[Card] = field(default_factory=list)
    session_id: Optional[int] = None
    is_shell: bool = True
    is_duckdb: bool = False
    had_error: bool = False
    cmd: str = ""
    workdir: str = ""

    @property
    def decisions(self) -> list[str]:
        return [c.chars for c in self.cards if c.ctype == "decision"]


def segment(records: list[dict]) -> list[Process]:
    """Group function_call/output pairs into logical processes.

    Pairs are matched by call_id. exec_command opens a process; subsequent
    write_stdin cards attach to it by session_id. A process ends at the card
    whose output reports "Process exited".
    """
    # Map call_id -> (call_record_idx, output_record_idx)
    call_idx: dict[str, int] = {}
    for i, r in enumerate(records):
        if _is_fc(r):
            call_idx[(r.get("payload") or {}).get("call_id")] = i
    out_for: dict[str, int] = {}
    for i, r in enumerate(records):
        if _is_fco(r):
            out_for[(r.get("payload") or {}).get("call_id")] = i

    # Build cards in call order.
    cards: list[Card] = []
    for cid, ci in call_idx.items():
        oi = out_for.get(cid)
        if oi is None:
            continue
        call = records[ci]
        out = _fco_output(records[oi])
        parsed = parse_fco(out)
        name = _fc_name(call)
        args = _fc_args(call)
        card = Card(idx_call=ci, idx_out=oi, kind=name, args=args,
                    out=out, parsed=parsed)
        if name == "write_stdin":
            card.session_id = args.get("session_id")
            card.chars = args.get("chars", "")
            card.yield_ms = args.get("yield_time_ms")
        elif name == "exec_command":
            card.session_id = parsed.get("session_id")
            card.yield_ms = args.get("yield_time_ms")
        cards.append(card)
    cards.sort(key=lambda c: c.idx_call)

    # Assemble processes.
    procs: list[Process] = []
    open_by_session: dict[int, Process] = {}
    cur: Optional[Process] = None
    for c in cards:
        if c.kind == "exec_command":
            cur = Process(cmd=c.args.get("cmd", ""),
                          workdir=c.args.get("workdir", ""))
            cur.cards.append(c)
            if c.parsed["exited"]:
                cur.session_id = None
                procs.append(cur)
                cur = None
            else:
                sid = c.parsed.get("session_id")
                cur.session_id = sid
                if sid is not None:
                    open_by_session[sid] = cur
                procs.append(cur)  # append now; keep filling via write_stdin
                cur = None
        elif c.kind == "write_stdin":
            p = open_by_session.get(c.session_id)
            if p is None:
                # orphan write_stdin (session already closed) — attach as its own
                p = Process(session_id=c.session_id)
                procs.append(p)
            p.cards.append(c)
            if c.parsed["exited"] and c.session_id in open_by_session:
                del open_by_session[c.session_id]
        else:
            # instant non-shell tool (update_plan, ...)
            p = Process(is_shell=False)
            p.cards.append(c)
            procs.append(p)

    for p in procs:
        _classify_process(p)
    return procs


def _classify_process(p: Process) -> None:
    if not p.is_shell:
        for c in p.cards:
            c.ctype = "meta"
        return
    # error = any non-shell exit code != 0 seen on a terminal card
    for c in p.cards:
        if c.parsed["exited"] and (c.parsed["exit_code"] not in (0, None)):
            p.had_error = True
    # duckdb-backed if any card's output carries a wrapper marker (a query
    # actually ran through the shim). We rely on OUTPUT markers, not the command
    # text: a command that merely writes a file containing "import duckdb"
    # (apply_patch / heredoc) must NOT count.
    joined_out = "\n".join(c.out for c in p.cards)
    if any(m in joined_out for m in _DUCK_MARKERS):
        p.is_duckdb = True
    # per-card classification
    for c in p.cards:
        if c.kind == "exec_command":
            c.ctype = "completed" if c.parsed["exited"] else "running"
        elif c.kind == "write_stdin":
            ch = (c.chars or "")
            if ch.strip() == "":
                c.ctype = "completed" if c.parsed["exited"] else "poll"
            else:
                c.ctype = "decision"


# Output markers emitted by the wrap_pool wrapper when a query actually runs
# through the shim (estimate table, killed-sweep notice, prefix materialization,
# proceed prompts). Any one of these means the process's timing depends on
# duckloop and must be re-run.
_DUCK_MARKERS = (
    "Estimated query results (estimated on a sample)",
    "Estimating the sweep on a sample",
    "Materializing prefix",
    "estimated on a sample",
    "Proceed to ",
    "Proceed with the rest",
    "Not proceeding to",
    "were killed for exceeding",
)


def _cmd_touches_duckdb(cmd: str) -> bool:
    return bool(cmd) and ("import duckdb" in cmd or "duckdb.connect" in cmd
                          or ".loop(" in cmd)


# ── inspection / reporting ───────────────────────────────────────────────────

def _short(s: str, n: int = 70) -> str:
    s = s.replace("\n", " ")
    return s if len(s) <= n else s[:n - 1] + "…"


def inspect(jsonl_path: str) -> None:
    records = load_records(jsonl_path)
    procs = segment(records)
    n_shell = sum(1 for p in procs if p.is_shell)
    n_duck = sum(1 for p in procs if p.is_duckdb)
    n_err = sum(1 for p in procs if p.had_error)
    print(f"records: {len(records)}   processes: {len(procs)}   "
          f"shell: {n_shell}   duckdb: {n_duck}   errored: {n_err}")
    print("─" * 100)
    for i, p in enumerate(procs):
        tag = ("DUCKDB" if p.is_duckdb else ("shell" if p.is_shell else "meta"))
        err = " ERR" if p.had_error else ""
        head = p.cmd if p.is_shell else p.cards[0].kind
        print(f"[{i:3d}] {tag:6s}{err} sid={p.session_id} cards={len(p.cards)}"
              f" decisions={p.decisions}")
        if p.is_shell:
            print(f"       cmd: {_short(head, 90)}")
        for c in p.cards:
            info = c.parsed
            state = (f"exit={info['exit_code']}" if info["exited"]
                     else (f"running sid={info['session_id']}" if info["running"]
                           else "?"))
            extra = []
            if info["has_estimate"]:
                extra.append("estimate")
            if info["has_proceed"]:
                extra.append("proceed?")
            if info["not_proceeding"]:
                extra.append("no-proceed")
            ch = repr(c.chars) if c.chars is not None else "-"
            print(f"         · {c.kind:12s} ctype={c.ctype:9s} "
                  f"chars={ch} yield={c.yield_ms} {state} {' '.join(extra)}")


# ── real executor: replay duckdb processes against an updated overlay ─────────
#
# Each duckdb process is self-contained (`cat > x.py <<PY … PY; python x.py`),
# so we execute duckdb processes IN ORDER in one persistent work/ dir and drive
# each through a PTY, feeding the ORIGINAL y/n decisions when the wrapper's
# proceed prompt appears. Non-duckdb / meta cards are NOT executed (held at
# recorded time) — re-running them would spuriously fail on wall-clock-named
# artifacts (e.g. `cat 173551.csv`).

import os
import pty
import select
import shutil
import signal
import subprocess
import time as _time

_PROMPT_RE = re.compile(r"Proceed [^\n]*?\[Y/N\]:", re.S)


class WrapExecutor:
    """Rebuilds a trial-identical sim project (updated duckloop overlay + fresh
    sample) and replays duckdb processes against it, measuring per-phase
    compute."""

    def __init__(self, sim_root: Path, variant: str, full_db: Path,
                 task_name: str, seed_files: list[Path], sampling: dict,
                 overall_timeout: float = 1800.0):
        self.sim_root = Path(sim_root)
        self.variant = variant
        self.full_db = Path(full_db)
        self.task_name = task_name
        self.seed_files = [Path(f) for f in seed_files]
        self.sampling = sampling
        self.overall_timeout = overall_timeout
        self.work: Optional[Path] = None
        self.env: dict = {}

    def setup(self) -> None:
        import tasks.runner as runner
        if self.sim_root.exists():
            shutil.rmtree(self.sim_root)
        self.sim_root.mkdir(parents=True)
        # Full DB (symlink — the sample builder only reads it).
        (self.sim_root / "db.duckdb").symlink_to(self.full_db.resolve())
        # task.md is required by setup (it appends the README); content is
        # irrelevant to tool timing.
        (self.sim_root / "task.md").write_text("# trace-sim placeholder\n")
        for f in self.seed_files:
            if f.is_file():
                shutil.copy2(f, self.sim_root / f.name)
        runner.setup_duckloop_variant(self.sim_root, self.variant, **self.sampling)
        self.work = self.sim_root / "work"
        self.env = {**os.environ,
                    **runner.duckloop_agent_env(self.sim_root, self.variant)}
        print(f"[sim] env ready: work={self.work}")

    def teardown(self) -> None:
        if self.sim_root.exists():
            shutil.rmtree(self.sim_root, ignore_errors=True)

    def run(self, proc: Process) -> ProcResult:
        """Replay one duckdb process; measure per-decision-bounded phase compute."""
        decisions = proc.decisions
        phases_ms, phases_out, exit_code, answered = self._pty_replay(
            proc.cmd, decisions)
        errored = exit_code not in (0, None)
        diverged = (answered != len(decisions))
        # Map measured phases onto the process's segments (= len(decisions)+1).
        n_seg = len(segments(proc))
        if len(phases_ms) != n_seg:
            diverged = True
        return ProcResult(phase_ms=phases_ms, phase_out=phases_out,
                          errored=errored, diverged=diverged,
                          exit_code=exit_code)

    def _pty_replay(self, cmd: str, decisions: list[str]):
        master, slave = pty.openpty()
        proc = subprocess.Popen(
            ["bash", "-c", cmd], cwd=str(self.work), env=self.env,
            stdin=slave, stdout=slave, stderr=slave, start_new_session=True)
        os.close(slave)
        buf = ""
        phase_start = _time.monotonic()
        phase_text_from = 0
        phases_ms: list[float] = []
        phases_out: list[str] = []
        answered = 0
        t0 = _time.monotonic()
        exit_code = None
        try:
            while True:
                rl, _, _ = select.select([master], [], [], 0.1)
                if rl:
                    try:
                        chunk = os.read(master, 65536)
                    except OSError:
                        chunk = b""
                    if chunk:
                        buf += chunk.decode(errors="replace")
                # A new proceed prompt appeared → close the current phase, answer.
                matches = list(_PROMPT_RE.finditer(buf))
                if len(matches) > answered:
                    now = _time.monotonic()
                    phases_ms.append((now - phase_start) * 1000.0)
                    phases_out.append(buf[phase_text_from:matches[answered].end()])
                    ans = decisions[answered] if answered < len(decisions) else "n\n"
                    try:
                        os.write(master, ans.encode())
                    except OSError:
                        pass
                    answered += 1
                    phase_start = now
                    phase_text_from = len(buf)
                rc = proc.poll()
                if rc is not None:
                    # Drain any remaining output.
                    while True:
                        rl, _, _ = select.select([master], [], [], 0.05)
                        if not rl:
                            break
                        try:
                            c = os.read(master, 65536)
                        except OSError:
                            c = b""
                        if not c:
                            break
                        buf += c.decode(errors="replace")
                    phases_ms.append((_time.monotonic() - phase_start) * 1000.0)
                    phases_out.append(buf[phase_text_from:])
                    exit_code = rc
                    break
                if _time.monotonic() - t0 > self.overall_timeout:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                    phases_ms.append((_time.monotonic() - phase_start) * 1000.0)
                    phases_out.append(buf[phase_text_from:] + "\n[sim: TIMEOUT]")
                    exit_code = -9
                    break
        finally:
            try:
                os.close(master)
            except OSError:
                pass
            if proc.poll() is None:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except OSError:
                    pass
        return phases_ms, phases_out, exit_code, answered


# ── timing model (telescoping gaps) ──────────────────────────────────────────
#
# parse_trace assigns each rollout entry a duration = (its timestamp) − (the
# previous entry's timestamp). e2e = last − first-llm; llm = Σ llm-entry
# durations; tool = e2e − llm. So to re-time the trace we only need to rewrite
# each entry's *leading gap*; the metrics fall out of parse_trace unchanged.
#
# A duckdb process is partitioned by its decisions into phases:
#   phase 0 = spawn → first proceed-prompt (the sample-pass compute)
#   phase k = send decision_k → next prompt / exit (larger/full-pass compute)
# The tool cards of phase k must sum to the measured phase-k compute; the llm
# gaps (reasoning before the exec and before each decision) are held fixed.

import datetime as _dt


def _ts_ms(iso: str) -> float:
    return _dt.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000


def _ms_iso(ms: float) -> str:
    return (_dt.datetime.fromtimestamp(ms / 1000, tz=_dt.timezone.utc)
            .strftime("%Y-%m-%dT%H:%M:%S.") + f"{int(ms % 1000):03d}Z")


def segments(proc: Process) -> list[list[Card]]:
    """Partition a shell process's tool cards into decision-bounded phases.

    seg 0 = exec + polls before the first decision; seg k = decision_k + polls
    before decision_{k+1}. A process with no decisions has a single segment.
    """
    segs: list[list[Card]] = []
    cur: list[Card] = []
    for c in proc.cards:
        if c.ctype == "decision" and cur:
            segs.append(cur)
            cur = [c]
        else:
            cur.append(c)
    if cur:
        segs.append(cur)
    return segs


@dataclass
class ProcResult:
    """What an executor reports for one re-run process: per-phase compute (ms),
    the real terminal stdout per phase, and whether it errored."""
    phase_ms: list[float]
    phase_out: list[str]
    errored: bool = False
    diverged: bool = False
    exit_code: Optional[int] = None


class MockExecutor:
    """Identity executor: returns each segment's ORIGINAL tool total, so the
    re-timed trace reproduces the source metrics exactly (a correctness check)."""
    def __init__(self, records: list[dict]):
        self.gaps = _gaps(records)
        self.records = records

    def run(self, proc: Process) -> ProcResult:
        segs = segments(proc)
        phase_ms, phase_out = [], []
        for seg in segs:
            phase_ms.append(sum(self.gaps[c.idx_out] for c in seg))
            phase_out.append(seg[-1].out)
        return ProcResult(phase_ms=phase_ms, phase_out=phase_out,
                          errored=proc.had_error)


def _gaps(records: list[dict]) -> list[float]:
    ts = [_ts_ms(r["timestamp"]) for r in records]
    gaps = [0.0] * len(records)
    for i in range(1, len(records)):
        gaps[i] = max(0.0, ts[i] - ts[i - 1])
    return gaps


def retime(records: list[dict], procs: list[Process],
           results: dict[int, ProcResult], formatter=None) -> list[dict]:
    """Rewrite record timestamps from re-run results.

    `results` maps a process's index-in-`procs` → ProcResult (only duckdb, no-
    error processes are re-run; others keep their original gaps). Returns a NEW
    record list (poll cards that the faster tool no longer needs are dropped).
    """
    gaps = _gaps(records)
    new_gap = list(gaps)                 # start from identity
    drop: set[int] = set()               # record indices to remove
    out_override: dict[int, str] = {}    # fco idx → real re-run output

    for pi, proc in enumerate(procs):
        res = results.get(pi)
        if res is None:
            continue
        segs = segments(proc)
        for si, seg in enumerate(segs):
            measured = res.phase_ms[si] if si < len(res.phase_ms) else \
                sum(gaps[c.idx_out] for c in seg)
            _fill_segment(seg, measured, gaps, new_gap, drop)
            # real output on the finishing (last surviving) card of the phase
            surv = [c for c in seg if c.idx_out not in drop]
            if surv and si < len(res.phase_out):
                fin = surv[-1]
                if formatter is not None:
                    terminal = (si == len(segs) - 1)
                    out_override[fin.idx_out] = formatter(
                        res.phase_out[si], new_gap[fin.idx_out], terminal,
                        res.exit_code, fin.session_id or proc.session_id)
                else:
                    out_override[fin.idx_out] = res.phase_out[si]

    # A dropped poll takes with it the reasoning that led into it (the agent's
    # "still running, keep waiting" thought never happens once the tool has
    # already finished). Walk back from each dropped write_stdin function_call
    # over contiguous reasoning entries.
    for idx in sorted(i for i in list(drop) if _is_fc(records[i])):
        j = idx - 1
        while (j >= 0 and j not in drop
               and records[j].get("type") == "response_item"
               and (records[j].get("payload") or {}).get("type") == "reasoning"):
            drop.add(j)
            j -= 1

    # Rebuild with surviving records + rewritten timestamps.
    out: list[dict] = []
    t = _ts_ms(records[0]["timestamp"])
    for i, r in enumerate(records):
        if i in drop:
            continue
        t += new_gap[i]
        nr = json.loads(json.dumps(r))       # deep copy
        nr["timestamp"] = _ms_iso(t)
        if i in out_override:
            nr["payload"]["output"] = out_override[i]
        out.append(nr)
    return out


def _fill_segment(seg: list[Card], measured_ms: float, gaps: list[float],
                  new_gap: list[float], drop: set[int]) -> None:
    """Lay a phase's measured compute across its tool cards, in order.

    Each card's window = its original gap (≈ its yield budget). A card finishes
    the phase when the remaining compute fits its window (or it's the last card);
    later poll cards are then dropped along with the llm reasoning that leads
    into them. If compute overflows every window (slower tool), the last card is
    extended to absorb it (decision D5)."""
    remaining = measured_ms
    n = len(seg)
    for j, c in enumerate(seg):
        window = gaps[c.idx_out]
        last = (j == n - 1)
        if remaining <= window or last:
            new_gap[c.idx_out] = remaining        # finishes here
            # drop the rest of the segment's cards (leftover polls)
            for later in seg[j + 1:]:
                _drop_poll(later, drop)
            remaining = 0.0
            break
        new_gap[c.idx_out] = window
        remaining -= window


def _drop_poll(card: Card, drop: set[int]) -> None:
    """Drop a poll card's fc+fco records and the reasoning leading into it."""
    drop.add(card.idx_call)
    drop.add(card.idx_out)


def compute_metrics(records: list[dict]) -> dict:
    """e2e / llm / tool (seconds) via parse_trace's rollout model."""
    import parse_trace as PT
    steps = PT.build_steps_codex_rollout(records)
    return PT.compute_latency_codex_rollout(records, steps)


# ── per-script duckloop compute benchmark ────────────────────────────────────
#
# Simplified mode: forget full-trace e2e reconstruction. For each script the
# agent ran, sum its PURE DB compute from duckloop_events (batch + exec
# intervals, excluding blocked-on-prompt gaps), then re-run the same script
# (replaying its y/n) against an updated overlay and compare that compute.

def load_events(path: str | Path) -> dict:
    """duckloop_events.jsonl → {loop_id: [events in file order]}."""
    loops: dict = {}
    with open(path) as f:
        for ln in f:
            ln = ln.strip()
            if not ln:
                continue
            d = json.loads(ln)
            loops.setdefault(d.get("loop_id"), []).append(d)
    return loops


def loop_compute_s(evs: list[dict]) -> float:
    """Pure DB compute for one loop: Σ(batch_end−batch_start) +
    Σ(exec_end−exec_start), using the monotonic clock. Excludes loop setup,
    inter-batch proceed-waits, and teardown."""
    total = 0.0
    stack: dict = {}
    for e in evs:
        ev = e.get("event")
        if ev in ("batch_start", "exec_start"):
            stack.setdefault(ev, []).append(e.get("mono", 0.0))
        elif ev == "batch_end" and stack.get("batch_start"):
            total += e.get("mono", 0.0) - stack["batch_start"].pop()
        elif ev == "exec_end" and stack.get("exec_start"):
            total += e.get("mono", 0.0) - stack["exec_start"].pop()
    return total


def _proc_window_unix(proc: Process, records: list[dict]) -> tuple[float, float]:
    t0 = _ts_ms(records[proc.cards[0].idx_call]["timestamp"]) / 1000.0
    t1 = _ts_ms(records[proc.cards[-1].idx_out]["timestamp"]) / 1000.0
    return t0, t1


def map_events_to_procs(procs: list[Process], records: list[dict],
                        events_path: str | Path, tol: float = 2.0) -> dict:
    """Assign each loop_id to the duckdb process whose card time-window contains
    the loop's first event (wall clock). Returns {proc_idx: {"compute_s", "loops"}}."""
    loops = load_events(events_path)
    # window per duckdb process
    wins = {}
    for pi, p in enumerate(procs):
        if p.is_shell and p.is_duckdb:
            wins[pi] = _proc_window_unix(p, records)
    out = {pi: {"compute_s": 0.0, "loops": []} for pi in wins}
    for lid, evs in loops.items():
        w = evs[0].get("wall", 0.0)
        # nearest process whose window contains w (with tolerance)
        best = None
        for pi, (t0, t1) in wins.items():
            if t0 - tol <= w <= t1 + tol:
                best = pi
                break
        if best is None:  # fall back to nearest window midpoint
            best = min(wins, key=lambda pi: abs(w - sum(wins[pi]) / 2)) if wins else None
        if best is not None:
            out[best]["compute_s"] += loop_compute_s(evs)
            out[best]["loops"].append(lid)
    return out


def _script_label(cmd: str) -> str:
    """A short human label for a script: the .py it writes/runs, else head of cmd."""
    m = re.search(r"(?:cat|tee)\s*>\s*([\w./-]+\.py)", cmd) or \
        re.search(r"python3?\s+([\w./-]+\.py)", cmd) or \
        re.search(r"([\w./-]+\.py)", cmd)
    if m:
        return Path(m.group(1)).name
    return _short(cmd, 40)


def bench(trial_dir: str, variant: str, full_db: Optional[str], sampling: dict,
          task: Optional[str] = None, sim_root: Optional[str] = None,
          keep_env: bool = False, old_only: bool = False,
          out_csv: Optional[str] = None) -> dict:
    """Per-script duckloop compute benchmark: old (trace events) vs new (re-run
    events) pure DB compute, one row per script."""
    import tasks.runner as runner
    trial = Path(trial_dir)
    records = load_records(trial / "raw_trace.jsonl")
    procs = segment(records)
    events_path = trial / "duckloop_events.jsonl"
    old_map = map_events_to_procs(procs, records, events_path)
    duck = [(pi, p) for pi, p in enumerate(procs)
            if p.is_shell and p.is_duckdb and not p.had_error]

    rows = []  # (pi, label, decisions, old_s, new_s, status)
    if old_only:
        for pi, p in duck:
            rows.append((pi, _script_label(p.cmd), p.decisions,
                         old_map.get(pi, {}).get("compute_s", 0.0), None, "old"))
        _print_bench(rows, variant, old_only=True)
        return {"rows": rows}

    # --- re-run each script and harvest new compute from its own events file ---
    task_name = task or runner.resolve_task_name(trial) or trial.name.split("_vanilla")[0]
    tag = _time.strftime("%y%m%d_%H%M%S")
    sroot = Path(sim_root) if sim_root else \
        Path.home() / "paragent_scratch" / f"{task_name}_tracebench_{tag}"
    ex = WrapExecutor(sroot, variant, Path(full_db), task_name,
                      [p for p in (trial / "work").iterdir() if p.is_file()]
                      if (trial / "work").is_dir() else [], sampling)
    print(f"[bench] setting up {variant} env under {sroot} …")
    ex.setup()
    ev_dir = sroot / "_bench_events"
    ev_dir.mkdir(exist_ok=True)
    try:
        for n, (pi, p) in enumerate(duck):
            ev_file = ev_dir / f"proc{pi}.jsonl"
            ex.env["DUCKLOOP_LOG"] = str(ev_file)
            res = ex.run(p)
            new_s = 0.0
            if ev_file.is_file():
                for _lid, evs in load_events(ev_file).items():
                    new_s += loop_compute_s(evs)
            old_s = old_map.get(pi, {}).get("compute_s", 0.0)
            status = "ERR" if res.errored else ("diverged" if res.diverged else "ok")
            rows.append((pi, _script_label(p.cmd), p.decisions, old_s, new_s, status))
            print(f"  [{n+1}/{len(duck)}] proc#{pi} {_script_label(p.cmd):28s} "
                  f"old={old_s:7.2f}s new={new_s:7.2f}s  {status}")
    finally:
        if not keep_env:
            ex.teardown()
    _print_bench(rows, variant, old_only=False)
    if out_csv:
        _write_bench_csv(rows, out_csv)
        print(f"[bench] csv -> {out_csv}")
    return {"rows": rows}


def _print_bench(rows: list, variant: str, old_only: bool) -> None:
    print("─" * 78)
    if old_only:
        print(f"{'proc':>5} {'script':30s} {'decisions':12s} {'old_compute_s':>13}")
        for pi, lbl, dec, old_s, _new, _st in rows:
            print(f"{pi:>5} {lbl:30.30s} {''.join(d.strip() for d in dec):12s} "
                  f"{old_s:>13.2f}")
        tot = sum(r[3] for r in rows)
        print("─" * 78)
        print(f"{'TOTAL':>5} {'':30s} {'':12s} {tot:>13.2f}")
        return
    print(f"{'proc':>5} {'script':28.28s} {'y/n':8s} {'old_s':>8} {'new_s':>8} "
          f"{'delta_s':>8} {'delta%':>7}  status")
    ot = nt = 0.0
    for pi, lbl, dec, old_s, new_s, st in rows:
        d = (new_s - old_s)
        pct = (d / old_s * 100) if old_s else 0.0
        ot += old_s
        nt += new_s if st == "ok" else old_s
        yn = ''.join(x.strip() for x in dec)
        print(f"{pi:>5} {lbl:28.28s} {yn:8.8s} {old_s:>8.2f} {new_s:>8.2f} "
              f"{d:>+8.2f} {pct:>+6.1f}%  {st}")
    print("─" * 78)
    dt = nt - ot
    print(f"{'TOTAL':>5} {'':28s} {'':8s} {ot:>8.2f} {nt:>8.2f} {dt:>+8.2f} "
          f"{(dt/ot*100 if ot else 0):>+6.1f}%  (new keeps old for non-ok procs)")


def _write_bench_csv(rows: list, path: str) -> None:
    import csv
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["proc", "script", "decisions", "old_compute_s",
                    "new_compute_s", "delta_s", "status"])
        for pi, lbl, dec, old_s, new_s, st in rows:
            w.writerow([pi, lbl, ''.join(x.strip() for x in dec), f"{old_s:.4f}",
                        "" if new_s is None else f"{new_s:.4f}",
                        "" if new_s is None else f"{new_s - old_s:.4f}", st])


def _fmt_output(text: str, wall_ms: float, terminal: bool,
                exit_code: Optional[int], session_id: Optional[int]) -> str:
    """Wrap real re-run stdout in the codex exec_command/write_stdin output
    format so the simulated card reads like the original."""
    head = f"Wall time: {wall_ms / 1000.0:.4f} seconds"
    if terminal:
        state = f"Process exited with code {exit_code if exit_code is not None else 0}"
    else:
        state = f"Process running with session ID {session_id or 0}"
    return f"{head}\n{state}\nOutput:\n{text}"


def simulate(trial_dir: str, variant: str, full_db: str, sampling: dict,
             out_path: Optional[str] = None, keep_env: bool = False,
             sim_root: Optional[str] = None, task: Optional[str] = None) -> dict:
    """Full pipeline: parse a trial's trace, re-run its duckdb processes against
    the updated `variant` overlay, re-time, and write a simulated HTML + JSONL.
    Returns the before/after metrics."""
    import parse_trace as PT
    import tasks.runner as runner

    trial = Path(trial_dir)
    jsonl = trial / "raw_trace.jsonl"
    records = load_records(jsonl)
    procs = segment(records)
    task_name = task or runner.resolve_task_name(trial) or trial.name.split("_vanilla")[0]
    if runner.resolve_task_name(Path(f"{task_name}_x")) != task_name:
        raise SystemExit(
            f"[sim] task {task_name!r} does not resolve to a tasks/<task> dir; "
            f"pass --task explicitly (e.g. --task habitual_returner_discovery).")

    # Seed files = task inputs still present in the trial's work/ (templates etc).
    trial_work = trial / "work"
    seed = [p for p in trial_work.iterdir()
            if p.is_file()] if trial_work.is_dir() else []

    tag = _time.strftime("%y%m%d_%H%M%S")
    sroot = Path(sim_root) if sim_root else \
        Path.home() / "paragent_scratch" / f"{task_name}_tracesim_{tag}"
    ex = WrapExecutor(sroot, variant, Path(full_db), task_name, seed, sampling)
    print(f"[sim] setting up {variant} env under {sroot} …")
    ex.setup()

    results: dict[int, ProcResult] = {}
    duck = [(pi, p) for pi, p in enumerate(procs)
            if p.is_shell and p.is_duckdb and not p.had_error]
    print(f"[sim] replaying {len(duck)} duckdb processes …")
    guard_fail, diverged = [], []
    try:
        for n, (pi, p) in enumerate(duck):
            res = ex.run(p)
            status = ("ERR" if res.errored else
                      ("DIVERGED" if res.diverged else "ok"))
            tot = sum(res.phase_ms) / 1000.0
            print(f"  [{n + 1}/{len(duck)}] proc#{pi} phases={len(res.phase_ms)} "
                  f"compute={tot:.2f}s decisions={p.decisions} -> {status}")
            if res.errored:
                guard_fail.append(pi)          # no-error-before ⇒ must not error
            if res.diverged:
                diverged.append(pi)
                continue                        # keep original timing (flagged)
            results[pi] = res
    finally:
        if not keep_env:
            ex.teardown()

    if guard_fail:
        print(f"[sim] WARNING: {len(guard_fail)} process(es) errored on re-run "
              f"but were clean originally (proc idx {guard_fail}). The update may "
              f"have broken a previously-working call.")
    if diverged:
        print(f"[sim] NOTE: {len(diverged)} process(es) prompted a different "
              f"number of times than the original (proc idx {diverged}); kept "
              f"their original timing.")

    new_records = retime(records, procs, results, formatter=_fmt_output)
    before = compute_metrics(records)
    after = compute_metrics(new_records)

    out = Path(out_path) if out_path else (trial / f"raw_trace.sim_{tag}.html")
    out_jsonl = out.with_suffix(".jsonl")
    with open(out_jsonl, "w") as f:
        for r in new_records:
            f.write(json.dumps(r) + "\n")
    steps = PT.build_steps_codex_rollout(new_records)
    lat = PT.compute_latency_codex_rollout(new_records, steps)
    html = PT.render_page(new_records, steps, lat,
                          title=f"Trace Sim · {variant} · {trial.name}")
    out.write_text(html)

    print("─" * 60)
    print(f"  variant re-run : {variant}")
    print(f"  duckdb re-run  : {len(results)} / {len(duck)} "
          f"(diverged/kept: {len(diverged)}, errored: {len(guard_fail)})")
    print("─" * 60)
    for lbl, m in (("BEFORE", before), ("AFTER ", after)):
        print(f"  {lbl}  e2e={m['e2e_s']:8.1f}s  llm={m['llm_s']:8.1f}s  "
              f"tool={m['tool_s']:8.1f}s")
    d_e2e = after["e2e_s"] - before["e2e_s"]
    d_tool = after["tool_s"] - before["tool_s"]
    print(f"  DELTA e2e={d_e2e:+.1f}s ({d_e2e / before['e2e_s'] * 100:+.1f}%)  "
          f"tool={d_tool:+.1f}s ({d_tool / before['tool_s'] * 100:+.1f}%)")
    print("─" * 60)
    print(f"  html  -> {out}")
    print(f"  jsonl -> {out_jsonl}")
    return {"before": before, "after": after, "html": str(out)}


def selftest_identity(jsonl_path: str) -> None:
    records = load_records(jsonl_path)
    procs = segment(records)
    ex = MockExecutor(records)
    results = {pi: ex.run(p) for pi, p in enumerate(procs)
               if p.is_shell and p.is_duckdb and not p.had_error}
    new_records = retime(records, procs, results)
    before = compute_metrics(records)
    after = compute_metrics(new_records)
    print(f"records: {len(records)} -> {len(new_records)}   "
          f"reran duckdb procs: {len(results)}")
    print(f"  before  e2e={before['e2e_s']:.1f}  llm={before['llm_s']:.1f}  "
          f"tool={before['tool_s']:.1f}")
    print(f"  after   e2e={after['e2e_s']:.1f}  llm={after['llm_s']:.1f}  "
          f"tool={after['tool_s']:.1f}")
    ok = (abs(before["e2e_s"] - after["e2e_s"]) < 0.15
          and abs(before["tool_s"] - after["tool_s"]) < 0.15)
    print("  IDENTITY", "OK" if ok else "MISMATCH")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    pi = sub.add_parser("inspect", help="parse + segment + classify a trace")
    pi.add_argument("jsonl")
    ps = sub.add_parser("selftest", help="identity re-timing check")
    ps.add_argument("jsonl")
    pm = sub.add_parser("simulate",
                        help="re-run a trial's duckdb tools against an updated "
                             "overlay and write a simulated trace")
    pm.add_argument("trial_dir", help="trial folder containing raw_trace.jsonl")
    pm.add_argument("--variant", required=True,
                    choices=("wrap_pool", "wrap_pool_pertable"))
    pm.add_argument("--full-db", required=True, help="path to the full db.duckdb")
    pm.add_argument("--out", default=None, help="output html path")
    pm.add_argument("--sim-root", default=None,
                    help="where to build the sim project (default: scratch)")
    pm.add_argument("--keep-env", action="store_true",
                    help="don't delete the sim project dir afterwards")
    pm.add_argument("--task", default=None,
                    help="task name (default: resolved from the trial dir name)")
    # sampling params (sf100 duckloop regime defaults; see memory notes)
    pm.add_argument("--sf", type=int, default=100)
    pm.add_argument("--sample-ratio", type=float, default=0.001)
    pm.add_argument("--sample-min-rows", type=int, default=1000)
    pm.add_argument("--sample-max-rows", type=int, default=50000)
    pm.add_argument("--sample-ratio-large", type=float, default=0.01)
    pm.add_argument("--sample-min-rows-large", type=int, default=10000)
    pm.add_argument("--sample-max-rows-large", type=int, default=500000)
    pb = sub.add_parser("bench",
                        help="per-script duckloop compute benchmark (old events "
                             "vs new re-run events)")
    pb.add_argument("trial_dir")
    pb.add_argument("--variant", default="wrap_pool",
                    choices=("wrap_pool", "wrap_pool_pertable"))
    pb.add_argument("--full-db", default=None, help="full db.duckdb (omit with --old-only)")
    pb.add_argument("--task", default=None)
    pb.add_argument("--sim-root", default=None)
    pb.add_argument("--keep-env", action="store_true")
    pb.add_argument("--old-only", action="store_true",
                    help="just print old per-script compute from the trace events")
    pb.add_argument("--out-csv", default=None)
    pb.add_argument("--sf", type=int, default=100)
    pb.add_argument("--sample-ratio", type=float, default=0.001)
    pb.add_argument("--sample-min-rows", type=int, default=1000)
    pb.add_argument("--sample-max-rows", type=int, default=50000)
    pb.add_argument("--sample-ratio-large", type=float, default=0.01)
    pb.add_argument("--sample-min-rows-large", type=int, default=10000)
    pb.add_argument("--sample-max-rows-large", type=int, default=500000)
    args = ap.parse_args(argv)
    if args.cmd == "inspect":
        inspect(args.jsonl)
    elif args.cmd == "selftest":
        selftest_identity(args.jsonl)
    elif args.cmd == "bench":
        sampling = dict(
            sample_ratio=args.sample_ratio, min_rows=args.sample_min_rows,
            max_rows=args.sample_max_rows, sf=args.sf,
            ratio_large=args.sample_ratio_large,
            min_rows_large=args.sample_min_rows_large,
            max_rows_large=args.sample_max_rows_large,
        )
        if not args.old_only and not args.full_db:
            ap.error("bench requires --full-db unless --old-only")
        bench(args.trial_dir, args.variant, args.full_db, sampling,
              task=args.task, sim_root=args.sim_root, keep_env=args.keep_env,
              old_only=args.old_only, out_csv=args.out_csv)
    elif args.cmd == "simulate":
        sampling = dict(
            sample_ratio=args.sample_ratio, min_rows=args.sample_min_rows,
            max_rows=args.sample_max_rows, sf=args.sf,
            ratio_large=args.sample_ratio_large,
            min_rows_large=args.sample_min_rows_large,
            max_rows_large=args.sample_max_rows_large,
        )
        simulate(args.trial_dir, args.variant, args.full_db, sampling,
                 out_path=args.out, keep_env=args.keep_env,
                 sim_root=args.sim_root, task=args.task)


if __name__ == "__main__":
    main()
