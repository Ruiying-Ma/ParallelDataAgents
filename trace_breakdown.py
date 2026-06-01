#!/usr/bin/env python3
"""
Break down a Claude Code trace into latency tables.

Usage:
    python trace_breakdown.py <raw_trace.jsonl> [duckloop_events.jsonl]

Prints two human-readable tables:

  Table 1 — coarse split of end-to-end time into LLM vs Tool execution.
  Table 2 — decomposition of Tool execution into three blocks:
              * wasted time   (120s background pushes + idle waiting)
              * real work     (genuine long sweeps)
              * small work    (quick tool calls)
            Each row also reports the share attributable to tool calls that
            actually executed ``con.loop(...)`` of duckloop ("duckloop" column).

Timing follows parse_trace.py exactly:
  * a tool step's duration is (this tool_result's timestamp) - (previous LLM
    step's end timestamp);
  * end-to-end  = last step end - first user-message start;
  * LLM total   = sum of LLM step durations;
  * Tool total  = end-to-end - LLM total  (so it also captures wall-clock the
    agent spends *waiting* outside any single tool call — the "idle gap").

A tool step is labeled "uses duckloop" iff a ``loop_start`` event from
duckloop_events.jsonl has a wall timestamp inside the step's [start, end]
window. This is the true "con.loop(...) actually ran" signal — it catches
both inline ``con.loop`` and calls buried inside script files (e.g.
``python fd_discovery.py``), and ignores mere ``import duckloop``. The events
file is auto-located next to the trace unless given as a 2nd argument.
"""
import json
import os
import re
import sys
from datetime import datetime

# ── Tunables ──────────────────────────────────────────────────────────────────
# Claude Code auto-moves a foreground Bash to the background once it exceeds
# ~120s; the tool_result then carries this marker. Pushes are detected by the
# marker ONLY — a duration threshold would wrongly catch long blocking waits
# (e.g. a TaskOutput that blocks for 270s waiting on a background task).
BG_PUSH_MARKER = "Command running in background with ID"
REAL_SWEEP_MIN_S = 30.0  # a tool step >= this (not a push/wait) is "real work"


# ── Parsing (mirrors parse_trace.py) ────────────────────────────────────────────

def ts_to_s(iso: str) -> float:
    try:
        return datetime.fromisoformat(iso.replace('Z', '+00:00')).timestamp()
    except Exception:
        return 0.0


def result_text(tr: dict) -> str:
    res = tr.get('content', '')
    if isinstance(res, list):
        parts = [b.get('text', '') for b in res
                 if isinstance(b, dict) and b.get('type') == 'text']
        return '\n'.join(parts)
    return str(res)


def load_loop_starts(events_path: str) -> list:
    """Return sorted wall timestamps of every duckloop ``loop_start`` event."""
    if not events_path or not os.path.isfile(events_path):
        return None  # signals "no events file available"
    walls = []
    for line in open(events_path):
        line = line.strip()
        if not line:
            continue
        try:
            e = json.loads(line)
        except json.JSONDecodeError:
            continue
        if e.get('event') == 'loop_start' and isinstance(e.get('wall'), (int, float)):
            walls.append(e['wall'])
    return sorted(walls)


def build_steps(records: list) -> list:
    rel = sorted(
        [r for r in records
         if r.get('type') in ('user', 'assistant')
         and not r.get('isSidechain')
         and r.get('timestamp')],
        key=lambda r: r['timestamp'],
    )

    steps = []
    pending = {}  # tool_use_id -> tool_use block from the preceding LLM step
    i = 0
    while i < len(rel):
        r = rel[i]
        rtype = r['type']
        content = r.get('message', {}).get('content', '')

        if rtype == 'user':
            if isinstance(content, str) and content.strip():
                t = ts_to_s(r['timestamp'])
                steps.append({'kind': 'user', 'start': t, 'end': t})
                pending = {}
            elif isinstance(content, list):
                tr_blocks = [b for b in content
                             if isinstance(b, dict) and b.get('type') == 'tool_result']
                if tr_blocks:
                    end = ts_to_s(r['timestamp'])
                    prev_llm = next((s for s in reversed(steps) if s['kind'] == 'llm'), None)
                    start = prev_llm['end'] if prev_llm else end
                    uses = [pending.get(tr.get('tool_use_id', ''), {}) for tr in tr_blocks]
                    names = [u.get('name', '?') for u in uses]
                    inputs = [u.get('input', {}) for u in uses]
                    cmds = [u.get('input', {}).get('command', '') for u in uses]
                    steps.append({'kind': 'tool', 'start': start, 'end': end,
                                  'results': tr_blocks, 'names': names,
                                  'inputs': inputs, 'cmds': cmds})
            i += 1

        elif rtype == 'assistant':
            msg_id = r.get('message', {}).get('id', '')
            group = [r]
            j = i + 1
            while (j < len(rel)
                   and rel[j].get('type') == 'assistant'
                   and rel[j].get('message', {}).get('id') == msg_id):
                group.append(rel[j])
                j += 1
            blocks = [b for g in group for b in g.get('message', {}).get('content', [])
                      if isinstance(b, dict)]
            start = steps[-1]['end'] if steps else ts_to_s(group[0]['timestamp'])
            end = ts_to_s(group[-1]['timestamp'])
            steps.append({'kind': 'llm', 'start': start, 'end': end})
            pending = {b['id']: b for b in blocks if b.get('type') == 'tool_use'}
            i = j
        else:
            i += 1

    return steps


# ── Metrics ─────────────────────────────────────────────────────────────────────

# Tools the agent uses to wait on / manage an already-backgrounded task.
BG_WAIT_TOOLS = {'TaskOutput', 'TaskStop'}


def is_bg_push(step: dict) -> bool:
    """A foreground Bash auto-moved to background after ~120s (definitive marker)."""
    return any(BG_PUSH_MARKER in result_text(tr) for tr in step.get('results', []))


def is_bg_wait(step: dict) -> bool:
    """The agent blocking to wait on a background task: TaskOutput/TaskStop, or a
    Bash whose job is purely to sleep/poll (time.sleep). These burn wall-clock
    while the real work runs in the background — overhead, not new computation."""
    if any(n in BG_WAIT_TOOLS for n in step.get('names', [])):
        return True
    return any('time.sleep(' in c for c in step.get('cmds', []))


def classify(step: dict) -> str:
    """One of: bg_push | bg_wait | sweep | small. Order matters: a backgrounded
    sleep carries the push marker and is counted as a push, not a wait."""
    if is_bg_push(step):
        return 'bg_push'
    if is_bg_wait(step):
        return 'bg_wait'
    if (step['end'] - step['start']) >= REAL_SWEEP_MIN_S:
        return 'sweep'
    return 'small'


def uses_duckloop(step: dict, loop_starts: list) -> bool:
    """True iff a duckloop loop_start fired within this tool step's window."""
    if not loop_starts:
        return False
    lo, hi = step['start'], step['end']
    # linear scan is fine (few hundred events); keep it simple and robust.
    return any(lo <= w <= hi for w in loop_starts)


# ── Table 3 helpers ───────────────────────────────────────────────────────────

# Matches the background-task id the harness prints when it pushes a Bash call:
#   "Command running in background with ID: bmbl6lv50."
PUSH_ID_RE = re.compile(r'background with ID:\s*([A-Za-z0-9]+)')
# A `kill` of one or more numeric PIDs: "kill 1234", "kill -9 1234 5678".
# \bkill requires a word boundary, so "pkill"/"killall" (no PID) won't match,
# and the digit requirement skips the word "kill" used in prose/comments.
KILL_RE = re.compile(r'\bkill\b(?:\s+-\w+)*\s+((?:\d+\s*)+)')
# A `sample_ratio=` kwarg literal (loop_sampled variants only).
SAMPLE_RATIO_RE = re.compile(r'sample_ratio\s*=\s*([0-9]*\.?[0-9]+)')


def step_inline_loop(step: dict) -> bool:
    """True if a con.loop(...) call is written inline in this step's command
    text (so its kwargs are inspectable). A script-file call like
    `python fd_discovery.py` runs con.loop but hides its args from the trace."""
    return any('.loop(' in c for c in step.get('cmds', []))


def step_has_sample_ratio(step: dict) -> bool:
    """True if the command text specifies sample_ratio=x with 0 < x < 1."""
    for c in step.get('cmds', []):
        for m in SAMPLE_RATIO_RE.finditer(c):
            try:
                v = float(m.group(1))
            except ValueError:
                continue
            if 0.0 < v < 1.0:
                return True
    return False


def build_push_id_map(steps: list) -> dict:
    """task_id -> the tool step that launched it (the push step carrying the
    `...with ID: <task_id>` marker)."""
    m = {}
    for s in steps:
        if s['kind'] != 'tool':
            continue
        for tr in s.get('results', []):
            for tid in PUSH_ID_RE.findall(result_text(tr)):
                m.setdefault(tid, s)
    return m


def find_killed_originators(steps: list) -> dict:
    """Return {step_index: {'reason', 'kill_end'}} for every tool call that
    LAUNCHED a process which was later killed before finishing — via TaskStop
    or a bash `kill`. ``kill_end`` is the timestamp at which the kill took
    effect (the kill tool call's result), used to measure how long the process
    ran before being stopped.

    * TaskStop: its task_id maps (via the push marker) back to the launching
      step; a "Successfully stopped" result means the task was still running.
    * bash kill: parse the PID, find the first tool call whose OUTPUT printed
      that PID (the agent must have seen it somewhere to kill it), then trace
      back to the earliest tool call whose COMMAND launched that same process.
    """
    tool = [s for s in steps if s['kind'] == 'tool']
    for i, s in enumerate(steps):
        s['_i'] = i
    push_map = build_push_id_map(steps)
    killed = {}

    # (a) TaskStop -> originating push step (only if it was still running).
    for s in tool:
        for nm, inp, tr in zip(s.get('names', []), s.get('inputs', []),
                               s.get('results', [])):
            if nm != 'TaskStop':
                continue
            if 'Successfully stopped' not in result_text(tr):
                continue  # already finished / no-op stop -> not "killed unfinished"
            tid = inp.get('task_id', '')
            origin = push_map.get(tid)
            if origin is not None:
                killed.setdefault(origin['_i'],
                                  {'reason': 'TaskStop', 'kill_end': s['end']})

    # (b) bash kill <pid> -> trace the PID back to the launching tool call.
    for s in tool:
        pids = []
        for c in s.get('cmds', []):
            for m in KILL_RE.finditer(c):
                pids += re.findall(r'\d+', m.group(1))
        for pid in pids:
            origin = _trace_pid_to_origin(pid, steps)
            if origin is not None:
                killed.setdefault(origin['_i'],
                                  {'reason': 'bash kill', 'kill_end': s['end']})

    return killed


def _trace_pid_to_origin(pid: str, steps: list):
    """First tool call whose OUTPUT shows `pid`, then traced back to the tool
    call that actually started that process (which may not echo its own PID)."""
    tok = re.compile(r'(?<!\d)' + re.escape(pid) + r'(?!\d)')
    tool_sorted = sorted((s for s in steps if s['kind'] == 'tool'),
                         key=lambda s: s['start'])
    src = None
    for s in tool_sorted:
        if any(tok.search(result_text(tr)) for tr in s.get('results', [])):
            src = s
            break
    if src is None:
        return None
    # Trace back: the PID line (e.g. from `ps`/`pgrep`) usually carries the
    # command; match that command to an earlier launching call. If we can't,
    # the source call itself is the launcher (it printed its own $!).
    cmd_hint = _command_near_pid(src, tok)
    if cmd_hint:
        for s in tool_sorted:
            if s['start'] >= src['start']:
                break
            if any(cmd_hint in c for c in s.get('cmds', [])):
                return s
    return src


def _command_near_pid(step: dict, tok) -> str:
    """Pull a plausible command string off the output line that holds the PID
    (ps/pgrep format: '<pid> <command...>'). Empty if nothing usable."""
    for tr in step.get('results', []):
        for line in result_text(tr).splitlines():
            if tok.search(line):
                tail = tok.split(line, 1)[-1].strip()
                # keep a distinctive chunk (e.g. "python fd_discovery.py")
                tail = tail.strip()
                if len(tail) >= 4:
                    return tail[:60]
    return ""


def compute_table3(steps: list, loop_starts: list) -> dict:
    tool = [s for s in steps if s['kind'] == 'tool']
    total = len(tool)
    dl = [s for s in tool if uses_duckloop(s, loop_starts)]
    killed = find_killed_originators(steps)
    killed_dl = sum(1 for idx in killed if uses_duckloop(steps[idx], loop_starts))

    # initiate->kill interval: how long each killed process ran before being
    # stopped = (kill took effect) - (launching call started executing).
    intervals, intervals_dl = [], []
    for idx, info in killed.items():
        gap = info['kill_end'] - steps[idx]['start']
        intervals.append(gap)
        if uses_duckloop(steps[idx], loop_starts):
            intervals_dl.append(gap)
    avg = (sum(intervals) / len(intervals)) if intervals else None
    avg_dl = (sum(intervals_dl) / len(intervals_dl)) if intervals_dl else None

    return {
        'total': total,
        'has_events': loop_starts is not None,
        'r1_loop': len(dl),
        'r2_killed': len(killed),
        'r2_killed_dl': killed_dl,
        'r2_avg_interval': avg,
        'r2_avg_interval_dl': avg_dl,
        'r3_sampled': sum(1 for s in dl if step_has_sample_ratio(s)),
        # diagnostics for the caveat line
        'dl_script_only': sum(1 for s in dl if not step_inline_loop(s)),
    }


def compute(steps: list, loop_starts: list) -> dict:
    user_steps = [s for s in steps if s['kind'] == 'user']
    if not user_steps or not steps:
        raise SystemExit("Trace has no user/assistant steps to analyze.")

    e2e = steps[-1]['end'] - user_steps[0]['start']
    llm = sum(s['end'] - s['start'] for s in steps if s['kind'] == 'llm')
    tool = e2e - llm  # matches parse_trace.py

    # Per-bucket totals and the duckloop ("dl") subset of each.
    buckets = ('push', 'wait', 'sweep', 'small')
    b = {f'{p}_{k}': 0 for p in buckets for k in ('n', 't', 'dl_n', 'dl_t')}
    for s in (s for s in steps if s['kind'] == 'tool'):
        d = s['end'] - s['start']
        dl = uses_duckloop(s, loop_starts)
        pre = classify(s).replace('bg_', '')  # bg_push->push, bg_wait->wait
        b[f'{pre}_n'] += 1; b[f'{pre}_t'] += d
        if dl:
            b[f'{pre}_dl_n'] += 1; b[f'{pre}_dl_t'] += d

    tool_step_sum = b['push_t'] + b['wait_t'] + b['sweep_t'] + b['small_t']
    idle = tool - tool_step_sum  # wall-clock not inside any single tool call

    b.update({
        'e2e': e2e, 'llm': llm, 'tool': tool,
        'idle': idle,
        'wasted_t': b['push_t'] + b['wait_t'] + idle,
        'has_events': loop_starts is not None,
    })
    return b


# ── Rendering ─────────────────────────────────────────────────────────────────

def pct(part: float, whole: float) -> str:
    return f"{round(100 * part / whole)}%" if whole > 0 else "—"


def render_table(title: str, headers: list, rows: list) -> str:
    cols = [list(c) for c in zip(headers, *rows)] if rows else [[h] for h in headers]
    widths = [max(len(str(c)) for c in col) for col in cols]

    def line(cells):
        return "| " + " | ".join(str(c).ljust(w) for c, w in zip(cells, widths)) + " |"

    sep = "|-" + "-|-".join("-" * w for w in widths) + "-|"
    out = [title, line(headers), sep]
    out += [line(r) for r in rows]
    return "\n".join(out)


def main():
    if len(sys.argv) not in (2, 3):
        print(__doc__)
        sys.exit(1)

    path = sys.argv[1]
    try:
        records = [json.loads(l) for l in open(path) if l.strip()]
    except FileNotFoundError:
        print(f"Error: '{path}' not found", file=sys.stderr)
        sys.exit(1)

    # Locate the duckloop events file: explicit 2nd arg, else next to the trace.
    events_path = sys.argv[2] if len(sys.argv) == 3 else \
        os.path.join(os.path.dirname(os.path.abspath(path)), 'duckloop_events.jsonl')
    loop_starts = load_loop_starts(events_path)

    m = compute(build_steps(records), loop_starts)

    def s(x):
        return f"{x:.1f}s"

    # duckloop-column cell builders ------------------------------------------------
    NA_NOT_TOOL = "n/a (not a tool call)"

    def dl_count(dl_n, total_n):
        if not m['has_events']:
            return "no events file"
        return f"{dl_n} of {total_n}"

    def dl_time(dl_t, total_t):
        if not m['has_events']:
            return "no events file"
        return f"{s(dl_t)} ({pct(dl_t, total_t)})"

    # ── Table 1 ──────────────────────────────────────────────────────────────
    t1 = render_table(
        "Table 1 — End-to-end latency split",
        ["Metric", "Value"],
        [
            ["End-to-End execution", s(m['e2e'])],
            ["LLM execution",        f"{s(m['llm'])}  ({pct(m['llm'], m['e2e'])} of e2e)"],
            ["Tool execution",       f"{s(m['tool'])}  ({pct(m['tool'], m['e2e'])} of e2e)"],
        ],
    )

    # ── Table 2 ──────────────────────────────────────────────────────────────
    # duckloop column = the portion of each row attributable to tool calls that
    # actually executed con.loop(...). Two rows are n/a by construction:
    #   * idle  — not a tool call at all.
    #   * waits — a TaskOutput/TaskStop/sleep never *runs* con.loop. The strict
    #     definition (a tool must CALL con.loop) is never met by a wait. The only
    #     reason window-overlap would flag one is a *background* duckloop job's
    #     loop_start bleeding into the foreground wait window — a false positive.
    # So the wasted subtotal's duckloop figure counts pushes only.
    NA_WAIT = "n/a (waiting, not running)"
    wasted_dl_t = m['push_dl_t']
    t2 = render_table(
        "Table 2 — Tool-execution breakdown",
        ["Block", "Metric", "Value", "duckloop", "Explanation"],
        [
            ["WASTED", "# background pushes", str(m['push_n']),
             dl_count(m['push_dl_n'], m['push_n']),
             "Foreground Bash calls auto-moved to background after ~120s (marker-detected)"],
            ["WASTED", "Time of background pushes", s(m['push_t']),
             dl_time(m['push_dl_t'], m['push_t']),
             "Wall-clock those calls spent in foreground before the push (~120s each)"],
            ["WASTED", "Time of background waits", s(m['wait_t']),
             NA_WAIT if m['has_events'] else "no events file",
             "Wall-clock in polling actions (TaskOutput/TaskStop/sleep) blocked on background work; not real work"],
            ["WASTED", "Unattributed wait / idle", s(m['idle']),
             NA_NOT_TOOL,
             "Tool-bucket time inside no single call: notification gaps + ScheduleWakeup sleeps"],
            ["WASTED", "Subtotal (pushes+waits+idle)", s(m['wasted_t']),
             (dl_time(wasted_dl_t, m['wasted_t']) + " *") if m['has_events'] else dl_time(0, 0),
             "Total time lost to timeouts, blocking waits, and idling"],
            ["REAL",   "# real sweeps", str(m['sweep_n']),
             dl_count(m['sweep_dl_n'], m['sweep_n']),
             f"Tool calls >= {REAL_SWEEP_MIN_S:.0f}s that finished in foreground (not pushed/waiting)"],
            ["REAL",   "Time of real sweeps", s(m['sweep_t']),
             dl_time(m['sweep_dl_t'], m['sweep_t']),
             "Total wall-clock of genuine long-running computation"],
            ["SMALL",  "# small tool calls", str(m['small_n']),
             dl_count(m['small_dl_n'], m['small_n']),
             f"Tool calls under {REAL_SWEEP_MIN_S:.0f}s (reads, edits, quick queries, TaskCreate/Update)"],
            ["SMALL",  "Time of small tool calls", s(m['small_t']),
             dl_time(m['small_dl_t'], m['small_t']),
             "Total wall-clock of quick tool calls"],
        ],
    )

    # ── Table 3 ──────────────────────────────────────────────────────────────
    m3 = compute_table3(build_steps(records), loop_starts)

    def r1_val():
        if not m3['has_events']:
            return "no events file"
        return f"{m3['r1_loop']} ({m3['r1_loop']}/{m3['total']} = {pct(m3['r1_loop'], m3['total'])})"

    def r2_val():
        suffix = (f" ({m3['r2_killed_dl']} involve duckloop)"
                  if m3['has_events'] else "")
        return f"{m3['r2_killed']}{suffix}"

    def r2b_val():
        if m3['r2_avg_interval'] is None:
            return "n/a (none killed)"
        base = f"{m3['r2_avg_interval']:.1f}s"
        if not m3['has_events']:
            return base
        if m3['r2_avg_interval_dl'] is None:
            return base + " (n/a, no duckloop killed)"
        return base + f" ({m3['r2_avg_interval_dl']:.1f}s duckloop)"

    def r3_val():
        if not m3['has_events']:
            return "no events file"
        return f"{m3['r3_sampled']} (of {m3['r1_loop']} con.loop calls)"

    t3 = render_table(
        "Table 3 — duckloop usage, kills, and sampling",
        ["#", "Metric", "Value", "Explanation"],
        [
            ["1", "Tool calls using con.loop(...)", r1_val(),
             "Tool calls that actually ran con.loop (loop_start in window); ratio vs all tool calls"],
            ["2", "Killed-before-finishing tool calls", r2_val(),
             "Launching calls whose process was stopped unfinished (TaskStop on a running task, or traced-back bash kill <pid>); parens = how many ran con.loop"],
            ["2b", "Avg initiate→kill interval", r2b_val(),
             "Mean wall-clock a killed process ran before being stopped (kill time - launch start); parens = mean over the killed calls that ran con.loop"],
            ["3", "con.loop(...) with sample_ratio in (0,1)", r3_val(),
             "Of the con.loop calls, those whose inline command sets sample_ratio=x, 0<x<1 (loop_sampled variants)"],
        ],
    )

    print(t1)
    print()
    print(t2)
    print()
    print(t3)
    if m3['has_events'] and m3['dl_script_only']:
        print(f"  Row 3 caveat: {m3['dl_script_only']} of the {m3['r1_loop']} con.loop calls run via a "
              f"script file (e.g. `python foo.py`), so their args aren't in the trace and can't be "
              f"inspected for sample_ratio; they are not counted in row 3.")
    print()
    if m['has_events']:
        print(f"duckloop = share of the row from tool calls that actually ran con.loop(...), "
              f"matched via {os.path.basename(events_path)}.")
        print("  * waits & idle are n/a (a wait/idle never runs con.loop); the subtotal's "
              "duckloop figure counts the pushes portion only.")
    else:
        print(f"duckloop column unavailable: no events file at '{events_path}' "
              f"(pass it as a 2nd arg).")
    print()
    print("Note: Table 2's three blocks sum to Table 1's Tool execution:")
    print(f"      {s(m['wasted_t'])} (wasted) + {s(m['sweep_t'])} (real) "
          f"+ {s(m['small_t'])} (small) = {s(m['wasted_t'] + m['sweep_t'] + m['small_t'])}")


if __name__ == '__main__':
    main()
