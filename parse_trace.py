#!/usr/bin/env python3
"""
Parse and visualize a Claude Code conversation trace JSONL.

Prints latency breakdown to stdout and writes an interactive HTML visualization.

Usage:
    python parse_trace.py <trace.jsonl> [-o output.html]
"""
import argparse
import difflib
import json
import html as _html
import sys
from datetime import datetime, timezone
from pathlib import Path


# ── Helpers ──────────────────────────────────────────────────────────────────

def h(s) -> str:
    return _html.escape(str(s))

def ts_to_ms(iso: str) -> float:
    try:
        dt = datetime.fromisoformat(iso.replace('Z', '+00:00'))
        return dt.timestamp() * 1000
    except Exception:
        return 0.0

def ms_to_hms(ms: float) -> str:
    try:
        dt = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
        return dt.strftime("%H:%M:%S")
    except Exception:
        return "??"

def dur_s(ms: float) -> str:
    if ms <= 0:
        return "0s"
    if ms < 1000:           # sub-second (fast command / quick generation)
        return "<1s"
    return f"{round(ms / 1000)}s"


# ── Step Building ─────────────────────────────────────────────────────────────

def build_steps(records: list) -> list:
    """Parse conversation records into ordered list of step dicts."""
    rel = sorted(
        [r for r in records
         if r.get('type') in ('user', 'assistant')
         and not r.get('isSidechain')
         and r.get('timestamp')],
        key=lambda r: r['timestamp']
    )

    steps = []
    pending_uses: dict = {}  # tool_use_id -> tool_use block from last LLM step
    i = 0

    while i < len(rel):
        r = rel[i]
        rtype = r['type']
        content = r.get('message', {}).get('content', '')

        if rtype == 'user':
            if isinstance(content, str) and content.strip():
                t = ts_to_ms(r['timestamp'])
                steps.append({'kind': 'user', 'start_ms': t, 'end_ms': t,
                               'records': [r], 'text': content})
                pending_uses = {}

            elif isinstance(content, list):
                tr_blocks = [b for b in content
                             if isinstance(b, dict) and b.get('type') == 'tool_result']
                if tr_blocks:
                    end_ms = ts_to_ms(r['timestamp'])
                    prev_llm = next((s for s in reversed(steps) if s['kind'] == 'llm'), None)
                    start_ms = prev_llm['end_ms'] if prev_llm else end_ms
                    steps.append({'kind': 'tool', 'start_ms': start_ms, 'end_ms': end_ms,
                                  'records': [r], 'results': tr_blocks,
                                  'uses': pending_uses})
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

            content_blocks = []
            for g in group:
                for blk in g.get('message', {}).get('content', []):
                    if isinstance(blk, dict):
                        content_blocks.append(blk)

            # Use the first record with meaningful token counts
            usage = next(
                (g.get('message', {}).get('usage', {})
                 for g in group
                 if g.get('message', {}).get('usage', {}).get('output_tokens', 0) > 1),
                {}
            )

            start_ms = steps[-1]['end_ms'] if steps else ts_to_ms(group[0]['timestamp'])
            end_ms = ts_to_ms(group[-1]['timestamp'])

            pending_uses = {b['id']: b for b in content_blocks if b.get('type') == 'tool_use'}

            steps.append({
                'kind': 'llm',
                'start_ms': start_ms, 'end_ms': end_ms,
                'records': group,
                'content': content_blocks,
                'usage': usage,
                'model': group[0].get('message', {}).get('model', ''),
                'stop_reason': group[-1].get('message', {}).get('stop_reason', ''),
            })
            i = j
        else:
            i += 1

    return steps


def compute_latency(steps: list) -> dict:
    user_steps = [s for s in steps if s['kind'] == 'user']
    if not user_steps or not steps:
        return {'e2e_s': 0, 'llm_s': 0, 'tool_s': 0}
    first_ms = user_steps[0]['start_ms']
    last_ms = steps[-1]['end_ms']
    e2e_ms = last_ms - first_ms
    llm_ms = sum(s['end_ms'] - s['start_ms'] for s in steps if s['kind'] == 'llm')
    tool_ms = e2e_ms - llm_ms
    return {
        'e2e_s': round(e2e_ms / 1000, 1),
        'llm_s': round(llm_ms / 1000, 1),
        'tool_s': round(tool_ms / 1000, 1),
    }


# ── Codex event traces ─────────────────────────────────────────────────────────
# run_codex.py emits a different shape than Claude Code: a "metadata" line plus
# "event" records (each with a "method" like item/completed and an "item" with a
# "type"). We convert those into the SAME step dicts the renderers/latency use,
# so everything downstream works unchanged.

def is_codex_trace(records: list) -> bool:
    if any(r.get('type') in ('user', 'assistant') for r in records):
        return False  # Claude Code native format
    if any(r.get('recordType') == 'metadata' and r.get('agent') == 'codex' for r in records):
        return True
    return any('method' in r for r in records)


def _cx(d: dict, *keys, default=''):
    """First non-empty value among keys (handles snake_case/camelCase aliases)."""
    for k in keys:
        if isinstance(d, dict) and d.get(k) not in (None, ''):
            return d[k]
    return default


def _codex_llm_blocks(item: dict) -> list:
    if item.get('type') == 'agentMessage':
        return [{'type': 'text', 'text': _cx(item, 'text')}]
    txt = _cx(item, 'text', 'summary')          # reasoning
    if isinstance(txt, list):
        txt = '\n'.join(str(x) for x in txt)
    return [{'type': 'thinking', 'thinking': str(txt)}]


def _codex_tool_view(item: dict):
    """Return (display_name, input_dict, output_str, is_error) for a tool item."""
    itype = item.get('type', 'tool')
    if itype == 'commandExecution':
        out = _cx(item, 'aggregatedOutput', 'aggregated_output', 'output')
        code = _cx(item, 'exitCode', 'exit_code', default='0')
        return 'Bash', {'command': _cx(item, 'command')}, out, str(code) not in ('0', '')
    if itype == 'fileChange':
        changes = _cx(item, 'changes', default=[])
        return 'FileChange', {'changes': changes}, json.dumps(changes)[:2000], False
    if itype == 'mcpToolCall':
        inp = {'server': _cx(item, 'server'), 'tool': _cx(item, 'tool'),
               'arguments': _cx(item, 'arguments')}
        return (f"mcp:{_cx(item, 'tool')}", inp,
                str(_cx(item, 'result', 'error')), bool(_cx(item, 'error')))
    if itype in ('webSearch', 'web_search_call'):
        return 'WebSearch', {'action': _cx(item, 'action')}, '', False
    if itype == 'error':
        return 'Error', {}, _cx(item, 'message', 'error'), True
    return itype, {}, '', False


def merge_consecutive_llm_steps(steps: list, max_gap_ms: float = 2000) -> list:
    """Merge consecutive llm steps that the model emitted as ONE continuous
    generation (a ``reasoning`` item immediately followed by its ``agentMessage``,
    whose start equals the reasoning's end) into a single turn-level llm step.
    This mirrors Claude, which records thinking + text + tool_use of one assistant
    message as one step.

    Only TEMPORALLY CONTIGUOUS llm steps merge (inter-step gap <= max_gap_ms).
    A large gap is NOT intra-turn latency — it's the model pausing while a
    long-running command/query executes (it drips periodic status messages while
    it waits). That wait must stay in the tool remainder (tool = e2e - llm), so we
    deliberately do not span it. The reasoning→agentMessage gap is ~0s while
    between-turn waits are tens of seconds, so the split is unambiguous.

    The merged step spans first.start_ms → last.end_ms, concatenates content
    blocks, and keeps the last non-empty usage / the first model."""
    merged: list = []
    for s in steps:
        if (s['kind'] == 'llm' and merged and merged[-1]['kind'] == 'llm'
                and s['start_ms'] - merged[-1]['end_ms'] <= max_gap_ms):
            prev = merged[-1]
            prev['end_ms'] = s['end_ms']
            prev['content'] = prev.get('content', []) + s.get('content', [])
            prev['records'] = prev.get('records', []) + s.get('records', [])
            if s.get('usage'):
                prev['usage'] = s['usage']
            if s.get('stop_reason'):
                prev['stop_reason'] = s['stop_reason']
            if not prev.get('model') and s.get('model'):
                prev['model'] = s['model']
        else:
            merged.append(dict(s))
    return merged


def build_steps_codex(records: list) -> list:
    meta = next((r for r in records if r.get('recordType') == 'metadata'), {})
    events = [r for r in records if r.get('recordType') == 'event']

    starts: dict = {}
    completed: list = []   # (item, start_ms, end_ms)
    for r in events:
        method = r.get('method', '')
        item = r.get('item') or {}
        iid = item.get('id') or f"seq{r.get('seq')}"
        if method == 'item/started':
            starts[iid] = _cx(r, 'startedAtMs', 'started_at_ms', default=None)
        elif method == 'item/completed':
            end = _cx(r, 'completedAtMs', 'completed_at_ms', default=None)
            start = starts.get(iid)
            if start is None and end is not None:
                dur = _cx(item, 'durationMs', 'duration_ms', default=0) or 0
                start = end - dur
            completed.append((item, start, end))

    ms_vals = [m for (_, s, e) in completed for m in (s, e) if m is not None]
    first_ms = min(ms_vals) if ms_vals else 0

    steps: list = []
    if meta.get('prompt') and first_ms:
        steps.append({'kind': 'user', 'start_ms': first_ms, 'end_ms': first_ms,
                      'text': meta['prompt'], 'records': []})

    for idx, (item, s, e) in enumerate(completed):
        if s is None and e is None:
            continue
        s = s if s is not None else e
        e = e if e is not None else s
        itype = item.get('type')
        if itype == 'userMessage':
            steps.append({'kind': 'user', 'start_ms': s, 'end_ms': e,
                          'text': _cx(item, 'text'), 'records': []})
        elif itype in ('reasoning', 'agentMessage'):
            steps.append({'kind': 'llm', 'start_ms': s, 'end_ms': e,
                          'content': _codex_llm_blocks(item), 'usage': {},
                          'model': meta.get('model', ''), 'stop_reason': '', 'records': []})
        else:
            name, inp, out, err = _codex_tool_view(item)
            tid = str(idx)
            steps.append({'kind': 'tool', 'start_ms': s, 'end_ms': e,
                          'results': [{'tool_use_id': tid, 'content': out, 'is_error': err}],
                          'uses': {tid: {'name': name, 'input': inp}}, 'records': []})

    # Attach token usage to the last LLM step (for the HTML token boxes). Codex
    # reports usage as {"last": {...}, "total": {...}}; the "last" request is the
    # final turn, whose inputTokens is the final context size. inputTokens
    # INCLUDES the cached portion (OpenAI convention), so split it into new-input
    # vs cache_read to match the Claude fields (final ctx = new + cache_read).
    usage = meta.get('usage') or {}
    last = usage.get('last') if isinstance(usage.get('last'), dict) else usage
    if last:
        inp = _cx(last, 'inputTokens', 'input_tokens', default=0)
        cached = _cx(last, 'cachedInputTokens', 'cached_input_tokens', default=0)
        norm = {'input_tokens': max(0, inp - cached),
                'output_tokens': _cx(last, 'outputTokens', 'output_tokens', default=0),
                'cache_read_input_tokens': cached}
        for st in reversed(steps):
            if st['kind'] == 'llm':
                st['usage'] = norm
                break
    return merge_consecutive_llm_steps(steps)


def compute_latency_codex(steps: list) -> dict:
    """e2e from the full span; LLM measured directly (reasoning + agentMessage
    item durations); tool is the remainder (tool_time = e2e - llm). This mirrors
    the native Claude computation (compute_latency) so codex and claude traces
    use the SAME method: measure the model's own steps, attribute everything else
    (command/file/mcp execution + overhead) to tools.

    Used for the synthesized-event codex trace (now stored as raw_trace.jsonl).
    The native rollout has its own parser (compute_latency_codex_rollout) because
    there the LLM steps are point events with no measurable duration."""
    if not steps:
        return {'e2e_s': 0, 'llm_s': 0, 'tool_s': 0}
    e2e_ms = max(s['end_ms'] for s in steps) - min(s['start_ms'] for s in steps)
    llm_ms = sum(s['end_ms'] - s['start_ms'] for s in steps if s['kind'] == 'llm')
    tool_ms = max(0, e2e_ms - llm_ms)
    return {
        'e2e_s': round(e2e_ms / 1000, 1),
        'llm_s': round(llm_ms / 1000, 1),
        'tool_s': round(tool_ms / 1000, 1),
    }


# ── Codex native rollout traces ────────────────────────────────────────────────
# The Codex runtime writes its own verbatim session file (run_codex.py now copies
# it in as raw_trace.jsonl). Records are {"timestamp", "type", "payload"} where
# type is session_meta / turn_context / event_msg / response_item. We map them to
# the same step dicts as everything else.

def is_codex_rollout(records: list) -> bool:
    return any(
        isinstance(r, dict) and 'payload' in r
        and r.get('type') in ('session_meta', 'turn_context', 'event_msg', 'response_item')
        for r in records
    )


def _rollout_tool_view(name: str, call_payload: dict):
    """(display_name, input_dict) for a function_call / custom_tool_call."""
    if name in ('exec_command', 'shell', 'local_shell'):
        cmd = ''
        args = call_payload.get('arguments')
        if isinstance(args, str):
            try:
                cmd = json.loads(args).get('cmd', '')
            except Exception:
                cmd = args
        elif isinstance(args, dict):
            cmd = args.get('cmd', '')
        if isinstance(cmd, list):
            cmd = ' '.join(str(x) for x in cmd)
        return 'Bash', {'command': cmd}
    if name == 'apply_patch':
        return 'apply_patch', {'patch': call_payload.get('input', '')}
    return (name or 'tool',
            {'arguments': call_payload.get('arguments') or call_payload.get('input', '')})


def _rollout_entry_step(r: dict, calls: dict) -> dict:
    """Turn ONE rollout record into a renderable step dict (kind + preview +
    body_html). Timing (start_ms/end_ms) is filled in by the caller.

    Each entry's duration is the interval LEADING UP TO it (prev entry → this
    entry), i.e. the work that produced this record. `kind` drives both the card
    color and the latency bucket accordingly:
      tool — function_call_output: the interval call→output is command execution
      llm  — reasoning / agent_reasoning / agent_message / message / function_call / token_count:
             the model thinking, or generating its next reasoning/call/message
      user — user_message / user-role message
      meta — session_meta / turn_context / task_started|complete
    """
    t = r.get('type')
    p = r.get('payload') or {}
    pt = p.get('type')
    rtype = f"{t}/{pt}" if pt else str(t)

    def meta(preview, body=None):
        body_html = body if body is not None else sec_pre(rtype, json.dumps(p, indent=2)[:4000])
        return {'kind': 'meta', 'preview': preview, 'body_html': body_html}

    if t == 'session_meta':
        return meta(f"session_meta · {p.get('model_provider', '')} · cli {p.get('cli_version', '')}")
    if t == 'turn_context':
        return meta(f"turn_context · model={p.get('model', '')} · approval={p.get('approval_policy', '')}")
    if t == 'event_msg':
        if pt == 'user_message':
            txt = p.get('message', '')
            return {'kind': 'user', 'preview': txt.replace('\n', ' ')[:120],
                    'body_html': sec_pre('Message', txt)}
        if pt == 'agent_message':
            txt = p.get('message', '')
            return {'kind': 'llm', 'preview': ('\U0001f4ac ' + txt.replace('\n', ' '))[:120],
                    'body_html': sec_pre('Response', txt)}
        if pt == 'agent_reasoning':
            # Reasoning summary (e.g. Gemini with forced reasoning); its leading
            # interval is the model thinking, so it is llm, not dropped meta.
            txt = p.get('text', '')
            return {'kind': 'llm', 'preview': txt.replace('\n', ' ')[:120] or '[reasoning]',
                    'body_html': sec_pre('Reasoning', txt)}
        if pt == 'token_count':
            # Logged right after a model response completes; its leading interval
            # (since the prior entry) is model work. Bucket as llm (≈0 in practice).
            tot = ((p.get('info') or {}).get('total_token_usage')) or {}
            return {'kind': 'llm',
                    'preview': (f"token_count · total={tot.get('total_tokens', 0)} "
                                f"(in={tot.get('input_tokens', 0)} out={tot.get('output_tokens', 0)})"),
                    'body_html': sec_pre(rtype, json.dumps(p, indent=2)[:4000])}
        return meta(rtype)
    if t == 'response_item':
        if pt == 'reasoning':
            summ = p.get('summary') or p.get('text') or ''
            if isinstance(summ, list):
                summ = '\n'.join(str(x) for x in summ)
            summ = str(summ)
            if summ.strip():
                return {'kind': 'llm', 'preview': summ.replace('\n', ' ')[:120],
                        'body_html': sec_pre('Reasoning', summ)}
            return {'kind': 'llm', 'preview': '[reasoning]',
                    'body_html': sec('Reasoning', '<div class="diff-empty">(encrypted / no summary)</div>')}
        if pt in ('function_call', 'custom_tool_call'):
            # Leading interval = model generated this call → llm.
            disp, inp = _rollout_tool_view(p.get('name', ''), p)
            return {'kind': 'llm', 'preview': '→ ' + tool_use_preview(disp, inp),
                    'body_html': sec(f'Tool Call · {disp}', render_tool_use_html(disp, inp))}
        if pt in ('function_call_output', 'custom_tool_call_output'):
            # Leading interval = call→output, i.e. command execution → tool.
            callp = calls.get(p.get('call_id'), {})
            out = p.get('output', '')
            if not isinstance(out, str):
                out = json.dumps(out)
            is_err = ('exited with code 0' not in out and 'Exit code: 0' not in out
                      and 'error' in out.lower()[:80])
            lbl, cls = ('Error Output', 'code code-err') if is_err else ('Output', 'code')
            return {'kind': 'tool', 'preview': ('↳ output: ' + out.replace('\n', ' '))[:120],
                    'body_html': sec(lbl, f'<pre class="{cls}">{h(out)}</pre>')}
        if pt == 'message':
            role = p.get('role', '')
            texts = []
            for b in (p.get('content') or []):
                if isinstance(b, dict):
                    texts.append(b.get('text') or b.get('input_text') or b.get('output_text') or '')
                else:
                    texts.append(str(b))
            txt = '\n'.join(x for x in texts if x)
            kind = 'user' if role == 'user' else 'llm'
            lbl = 'Message' if role == 'user' else 'Response'
            return {'kind': kind, 'preview': (f"{role}: " + txt.replace('\n', ' '))[:120],
                    'body_html': sec_pre(lbl, txt)}
    return meta(rtype)


def build_steps_codex_rollout(records: list) -> list:
    """One step PER rollout entry, in file order. Each entry's end is its own
    timestamp; its start is the PREVIOUS entry's timestamp (the first entry has
    zero duration). So an entry's duration is the interval that produced it.
    Durations telescope to cover the whole run with no gaps, so the timeline is
    fully contiguous (matching Claude traces)."""
    starts = [ts_to_ms(r.get('timestamp', '')) for r in records]
    n = len(records)

    # Map call_id -> the function_call payload, so an output card can show its cmd.
    calls: dict = {}
    for r in records:
        if r.get('type') == 'response_item':
            p = r.get('payload') or {}
            if p.get('type') in ('function_call', 'custom_tool_call'):
                calls[p.get('call_id')] = p

    steps: list = []
    for i, r in enumerate(records):
        e = starts[i]
        s = starts[i - 1] if i > 0 else e   # entry i spans prev-entry → this entry
        if s > e:                # guard against any out-of-order/missing timestamp
            s = e
        step = _rollout_entry_step(r, calls)
        p = r.get('payload') or {}
        step['rtype'] = f"{r.get('type')}/{p.get('type')}" if p.get('type') else str(r.get('type'))
        step['start_ms'] = s
        step['end_ms'] = e
        step['usage'] = {}
        steps.append(step)

    steps = _refine_rollout_steps(steps)

    # Final cumulative token usage (last token_count) → last llm step, for the
    # header token boxes. Codex's input_tokens already includes the cached part,
    # so split it so final ctx = new-input + cache_read isn't double-counted.
    tok = None
    for r in records:
        if r.get('type') == 'event_msg' and (r.get('payload') or {}).get('type') == 'token_count':
            tok = (r['payload'].get('info') or {}).get('total_token_usage') or tok
    if tok:
        cached = tok.get('cached_input_tokens', 0)
        norm = {'input_tokens': max(0, tok.get('input_tokens', 0) - cached),
                'output_tokens': tok.get('output_tokens', 0),
                'cache_read_input_tokens': cached}
        for st in reversed(steps):
            if st['kind'] == 'llm':
                st['usage'] = norm
                break
    return steps


def _rollout_block_label(s: dict) -> str:
    """REASONING / RESPONSE / TOOL CALL for an llm sub-step, derived from rtype."""
    rt = str(s.get('rtype', ''))
    if rt.endswith('reasoning'):
        return 'REASONING'
    if rt.endswith('agent_message') or rt.endswith('/message'):
        return 'RESPONSE'
    if rt.endswith('function_call') or rt.endswith('custom_tool_call'):
        return 'TOOL CALL'
    return str(s.get('kind', '')).upper()


def _merge_same_content_runs(steps: list, kind: str) -> list:
    """Merge consecutive steps of ``kind`` whose rendered content is identical
    into one (span first.start → last.end). Used to collapse a model response
    that the rollout records twice (event_msg/agent_message + response_item/
    message) and any equivalent user-message duplication."""
    out: list = []
    for s in steps:
        if (out and out[-1]['kind'] == kind and s['kind'] == kind
                and out[-1].get('body_html', '') == s.get('body_html', '')):
            out[-1]['end_ms'] = s['end_ms']
        else:
            out.append(dict(s))
    return out


def _validate_rollout_shape(steps: list) -> None:
    """Warn (never crash) if the refined trace deviates from the expected shape:
    1 system message, then 2 user messages (env + prompt), then iterations of an
    LLM run followed by its tool outputs (the final iteration may have no tool
    calls / outputs).

    Note: an iteration's LLM run may contain MULTIPLE reasoning and response
    blocks interleaved with tool calls — GPT-5 reasons, posts a status message,
    reasons again, then calls a tool, all in one turn. That is valid, so we do
    NOT constrain the per-iteration reasoning/response counts (an earlier
    "≤1 each" check produced false-positive warnings on real traces)."""
    def warn(msg):
        print(f"[parse_trace] rollout shape warning: {msg}", file=sys.stderr)

    kinds = [s['kind'] for s in steps]
    if kinds[:1] != ['system']:
        warn(f"expected first step 'system', got {kinds[:1]}")
    if kinds[1:3] != ['user', 'user']:
        warn(f"expected 2 user messages after system, got {kinds[1:3]}")

    i = 3
    while i < len(steps):
        if steps[i]['kind'] != 'llm':
            warn(f"step {i}: expected an LLM run to start an iteration, "
                 f"got '{steps[i]['kind']}'")
            i += 1
            continue
        while i < len(steps) and steps[i]['kind'] == 'llm':    # LLM run
            i += 1
        while i < len(steps) and steps[i]['kind'] == 'tool':   # tool outputs
            i += 1


def _make_llm_iteration_card(run: list) -> dict:
    """Collapse one iteration's run of llm sub-steps (reasoning + response +
    tool calls) into a single llm step rendered as one card. The card spans
    first.start → last.end; its preview is the RESPONSE message (falling back to
    the first tool call, then reasoning); each sub-step becomes a timed block
    (start, end, duration, label, content) inside the card body."""
    start_ms = run[0]['start_ms']
    end_ms = run[-1]['end_ms']

    def first_with(label):
        return next((s for s in run if _rollout_block_label(s) == label), None)
    chosen = (first_with('RESPONSE') or first_with('TOOL CALL')
              or first_with('REASONING') or run[0])
    preview = chosen.get('preview', '')

    blocks = []
    for s in run:
        bs, be = ms_to_hms(s['start_ms']), ms_to_hms(s['end_ms'])
        bd = dur_s(s['end_ms'] - s['start_ms'])
        hdr = (f'<div class="blk-hdr">'
               f'<span class="blk-lbl">{h(_rollout_block_label(s))}</span>'
               f'<span class="ts">{h(bs)} → {h(be)}</span>'
               f'<span class="dur">{h(bd)}</span>'
               f'</div>')
        blocks.append(f'<div class="blk">{hdr}{s.get("body_html", "")}</div>')

    return {'kind': 'llm', 'rtype': 'llm/iteration', 'usage': {},
            'start_ms': start_ms, 'end_ms': end_ms,
            'preview': preview, 'body_html': '\n'.join(blocks)}


def _refine_rollout_steps(steps: list) -> list:
    """Post-process the raw per-entry steps into a cleaner trace before timing.

    First pass (drop noise):
      1. deduplicate — drop an entry whose (start, end, content) exactly matches
         one already kept;
      2. drop token_count entries;
      3. drop everything in the META bucket (session_meta / turn_context / task_*).

    Then refine the survivors into the conversation's real shape:
      0. label the first message (the developer prompt) as a 'system' step;
      1. merge consecutive llm steps with identical content into one (collapses
         the agent_message/response-message duplication);
      2. merge consecutive user steps with identical content into one (collapses
         the prompt that appears as both response_item/message and
         event_msg/user_message);
      3. validate the expected shape and WARN (never crash) on deviation:
         1 system, 2 user (env + prompt), then iterations of an LLM run followed
         by its tool outputs;
      4. collapse each iteration's LLM run (reasoning + response + tool calls)
         into ONE card whose body lists each message as a timed block; tool
         outputs are left as separate cards (one per result).

    After this, one card == one step: LLM steps == iteration cards (sum their
    durations for LLM time), tool steps == tool-output cards, and
    tool time = e2e − LLM time."""
    kept: list = []
    seen: set = set()
    for s in steps:
        if s['kind'] == 'meta':
            continue
        if str(s.get('rtype', '')).endswith('token_count'):
            continue
        key = (round(s['start_ms']), round(s['end_ms']), s.get('body_html', ''))
        if key in seen:
            continue
        seen.add(key)
        kept.append(s)

    if not kept:
        return kept

    # 0. first surviving message is the developer/system prompt.
    kept[0] = dict(kept[0], kind='system')

    # 1 + 2. collapse content-identical consecutive duplicates.
    kept = _merge_same_content_runs(kept, 'llm')
    kept = _merge_same_content_runs(kept, 'user')

    # 3. sanity-check the resulting shape (warn only).
    _validate_rollout_shape(kept)

    # 4. fold each iteration's LLM run into one card.
    refined: list = []
    i = 0
    while i < len(kept):
        if kept[i]['kind'] != 'llm':
            refined.append(kept[i])
            i += 1
            continue
        run = []
        while i < len(kept) and kept[i]['kind'] == 'llm':
            run.append(kept[i])
            i += 1
        refined.append(_make_llm_iteration_card(run))
    return refined


def compute_latency_codex_rollout(records: list, steps: list) -> dict:
    """Timing on the REFINED trace (token_count + META dropped, deduped):
      e2e  = max(end) − min(start) over the surviving entries
      llm  = sum of the llm entries' durations
      tool = e2e − llm  (the remainder: command execution + any leftover gap)
    `steps` is already the refined list returned by build_steps_codex_rollout.

    e2e starts at the FIRST LLM message, not the trace's first record: the system
    + user setup steps precede the model's first turn, and their leading interval
    (session/prompt setup) is not agent work, so it must not inflate the tool
    remainder (tool = e2e − llm)."""
    if not steps:
        return {'e2e_s': 0, 'llm_s': 0, 'tool_s': 0}
    first_llm = next((s for s in steps if s['kind'] == 'llm'), None)
    start_ms = first_llm['start_ms'] if first_llm else min(s['start_ms'] for s in steps)
    e2e_ms = max(s['end_ms'] for s in steps) - start_ms
    llm_ms = sum(s['end_ms'] - s['start_ms'] for s in steps if s['kind'] == 'llm')
    tool_ms = max(0, e2e_ms - llm_ms)
    return {
        'e2e_s': round(e2e_ms / 1000, 1),
        'llm_s': round(llm_ms / 1000, 1),
        'tool_s': round(tool_ms / 1000, 1),
    }


# ── Tool Rendering ────────────────────────────────────────────────────────────

def tool_use_preview(name: str, inp: dict) -> str:
    if name == 'Bash':    return f"Bash: {inp.get('command', '')[:90]}"
    if name == 'Read':    return f"Read: {inp.get('file_path', '')}"
    if name == 'Write':   return f"Write: {inp.get('file_path', '')}"
    if name == 'Edit':    return f"Edit: {inp.get('file_path', '')}"
    if name == 'Agent':   return f"Agent: {(inp.get('description') or inp.get('prompt', ''))[:70]}"
    if name == 'ScheduleWakeup': return f"Schedule +{inp.get('delaySeconds', '')}s: {inp.get('reason', '')[:60]}"
    if name == 'TaskCreate': return f"TaskCreate: {inp.get('description', '')[:70]}"
    if name == 'TaskUpdate': return f"TaskUpdate({inp.get('task_id', '')}): {inp.get('status', '')}"
    if name == 'ToolSearch':  return f"ToolSearch: {inp.get('query', '')}"
    return f"{name}"


def render_edit_diff(path: str, old: str, new: str) -> str:
    diff = list(difflib.unified_diff(
        old.splitlines(keepends=True),
        new.splitlines(keepends=True),
        lineterm=''
    ))
    if not diff:
        return f'<div class="diff-path">{h(path)}</div><div class="diff-empty">(no changes)</div>'
    lines_html = []
    for line in diff[2:]:  # skip --- +++ file headers
        if line.startswith('+'):
            lines_html.append(f'<div class="d-add">{h(line)}</div>')
        elif line.startswith('-'):
            lines_html.append(f'<div class="d-del">{h(line)}</div>')
        elif line.startswith('@@'):
            lines_html.append(f'<div class="d-hdr">{h(line)}</div>')
        else:
            lines_html.append(f'<div class="d-ctx">{h(line)}</div>')
    return (f'<div class="diff-path">{h(path)}</div>'
            f'<div class="diff-block">{"".join(lines_html)}</div>')


def render_tool_use_html(name: str, inp: dict) -> str:
    if name == 'Edit':
        return render_edit_diff(
            inp.get('file_path', ''),
            inp.get('old_string', ''),
            inp.get('new_string', ''),
        )
    if name == 'Bash':
        cmd = inp.get('command', '')
        desc = inp.get('description', '')
        bg = inp.get('run_in_background', False)
        parts = []
        if desc:
            parts.append(f'<div class="desc-line">{h(desc)}</div>')
        bg_tag = ' <span class="bg-tag">background</span>' if bg else ''
        parts.append(f'<pre class="code">$ {h(cmd)}{bg_tag}</pre>')
        return '\n'.join(parts)
    if name == 'Write':
        return (f'<div class="diff-path">{h(inp.get("file_path", ""))}</div>'
                f'<pre class="code">{h(inp.get("content", ""))}</pre>')
    if name == 'Read':
        extras = ''
        if inp.get('limit'):  extras += f', limit={inp["limit"]}'
        if inp.get('offset'): extras += f', offset={inp["offset"]}'
        return f'<pre class="code">Read {h(inp.get("file_path", ""))}{h(extras)}</pre>'
    if name == 'Agent':
        sub = f' <span class="bg-tag">{h(inp.get("subagent_type", ""))}</span>' if inp.get('subagent_type') else ''
        desc = inp.get('description', '')
        prompt = inp.get('prompt', '')
        return (f'<div class="desc-line">{h(desc)}{sub}</div>'
                f'<pre class="code">{h(prompt)}</pre>')
    if name == 'ScheduleWakeup':
        return (f'<pre class="code">'
                f'delay: {h(str(inp.get("delaySeconds", "")))}s\n'
                f'reason: {h(inp.get("reason", ""))}\n'
                f'prompt: {h(inp.get("prompt", ""))}'
                f'</pre>')
    # Generic fallback
    rows = '\n'.join(f'{k}: {v}' for k, v in inp.items())
    return f'<pre class="code">{h(rows)}</pre>'


# ── Section / Card HTML ───────────────────────────────────────────────────────

def sec(label: str, inner_html: str) -> str:
    return (f'<div class="sec">'
            f'<div class="sec-lbl">{h(label)}</div>'
            f'<div class="sec-body">{inner_html}</div>'
            f'</div>')

def sec_pre(label: str, text: str, extra_class: str = '') -> str:
    cls = f'code {extra_class}'.strip()
    return sec(label, f'<pre class="{cls}">{h(text)}</pre>')


def make_card(kind: str, idx: int, start_ms: float, end_ms: float,
              preview: str, badge2: str, body_html: str) -> str:
    label = {'user': 'USER', 'llm': 'LLM', 'tool': 'TOOL', 'meta': 'META',
             'system': 'SYSTEM'}.get(kind, kind.upper())
    s = ms_to_hms(start_ms)
    e = ms_to_hms(end_ms)
    d = dur_s(end_ms - start_ms)
    tok_html = f'<span class="tok">{h(badge2)}</span>' if badge2 else ''
    hdr = (
        f'<span class="badge b-{kind}">{label}</span>'
        f'<span class="snum">#{idx}</span>'
        f'<span class="ts">{h(s)} → {h(e)}</span>'
        f'<span class="dur">{h(d)}</span>'
        f'<span class="prev">{h(preview)}</span>'
        f'{tok_html}'
    )
    if body_html.strip():
        return (
            f'<div class="card c-{kind}">'
            f'<details><summary class="chdr">'
            f'<span class="arr">▶</span>{hdr}'
            f'</summary><div class="cbody">{body_html}</div></details>'
            f'</div>\n'
        )
    return (
        f'<div class="card c-{kind}">'
        f'<div class="chdr chdr-flat"><span class="arr"> </span>{hdr}</div>'
        f'</div>\n'
    )


# ── Step Renderers ────────────────────────────────────────────────────────────

def render_user(step: dict, idx: int) -> str:
    text = step['text']
    preview = text.replace('\n', ' ')[:120]
    body = sec_pre('Message', text)
    return make_card('user', idx, step['start_ms'], step['end_ms'], preview, '', body)


def render_llm(step: dict, idx: int) -> str:
    content = step['content']
    usage = step.get('usage', {})

    thinking_text = '\n'.join(b.get('thinking', '') for b in content if b.get('type') == 'thinking')
    text_parts = [b.get('text', '') for b in content if b.get('type') == 'text']
    tool_uses = [b for b in content if b.get('type') == 'tool_use']

    if text_parts and any(t.strip() for t in text_parts):
        preview = ' '.join(text_parts).replace('\n', ' ')[:120]
    elif tool_uses:
        names = ', '.join(b.get('name', '?') for b in tool_uses)
        preview = f"[{len(tool_uses)} tool call(s): {names}]"
    elif thinking_text.strip():
        preview = thinking_text.replace('\n', ' ')[:120]
    elif any(b.get('type') == 'thinking' for b in content):
        # codex reasoning items carry no visible content (the chain-of-thought is
        # not exposed), so there's nothing to expand — label it rather than the
        # confusing empty "stop=" fallback.
        preview = '[reasoning]'
    else:
        preview = f"stop={step.get('stop_reason', '?')}"

    tok_parts = []
    in_t = usage.get('input_tokens', 0)
    out_t = usage.get('output_tokens', 0)
    cr = usage.get('cache_read_input_tokens', 0)
    cc = usage.get('cache_creation_input_tokens', 0)
    if in_t:  tok_parts.append(f"in={in_t}")
    if out_t: tok_parts.append(f"out={out_t}")
    if cr:    tok_parts.append(f"cache_r={cr}")
    if cc:    tok_parts.append(f"cache_new={cc}")

    parts = []
    if thinking_text.strip():
        parts.append(sec_pre('Thinking', thinking_text, 'thinking'))
    for t in text_parts:
        if t.strip():
            parts.append(sec_pre('Response', t))
    for b in tool_uses:
        name = b.get('name', '?')
        parts.append(sec(f'Tool Call · {name}',
                         render_tool_use_html(name, b.get('input', {}))))

    return make_card('llm', idx, step['start_ms'], step['end_ms'],
                     preview, '  '.join(tok_parts), '\n'.join(parts))


def render_tool(step: dict, idx: int) -> str:
    results = step.get('results', [])
    uses_ctx = step.get('uses', {})

    if results:
        first = results[0]
        use = uses_ctx.get(first.get('tool_use_id', ''), {})
        name = use.get('name', '?')
        preview = tool_use_preview(name, use.get('input', {}))
        if len(results) > 1:
            preview += f" (+{len(results) - 1} more)"
    else:
        preview = "(no results)"

    parts = []
    for tr in results:
        uid = tr.get('tool_use_id', '')
        use = uses_ctx.get(uid, {})
        name = use.get('name', '?')
        inp = use.get('input', {})
        is_err = tr.get('is_error', False)

        parts.append(sec(f'Command · {name}', render_tool_use_html(name, inp)))

        res = tr.get('content', '')
        if isinstance(res, list):
            texts = []
            for b in res:
                if not isinstance(b, dict): continue
                if b.get('type') == 'text': texts.append(b.get('text', ''))
                elif b.get('type') == 'tool_reference': texts.append(f"[tool: {b.get('tool_name','')}]")
            res = '\n'.join(texts)

        if res and str(res).strip():
            lbl = 'Error Output' if is_err else 'Output'
            cls = 'code code-err' if is_err else 'code'
            parts.append(sec(lbl, f'<pre class="{cls}">{h(str(res))}</pre>'))

    return make_card('tool', idx, step['start_ms'], step['end_ms'],
                     preview, '', '\n'.join(parts))


# ── HTML Page ─────────────────────────────────────────────────────────────────

CSS = """\
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:'JetBrains Mono','Fira Code','Cascadia Code',monospace;
     background:#0f0f0f;color:#d0d0d0;padding:20px;font-size:13px;line-height:1.5}

/* ── Page header ── */
.phdr{background:#161616;border:1px solid #262626;border-radius:8px;
      padding:16px 20px;margin-bottom:14px}
.phdr h1{color:#4fc3f7;font-size:16px;margin-bottom:10px;font-weight:600}
.meta{display:flex;gap:24px;flex-wrap:wrap;color:#555;font-size:12px;margin-bottom:14px}
.meta strong{color:#aaa}

/* ── Latency boxes ── */
.lat-row{display:flex;gap:10px;flex-wrap:wrap}
.lat-box{background:#111;border:1px solid #222;border-radius:6px;
         padding:10px 16px;flex:1;min-width:150px}
.lat-box.b-e2e {border-left:3px solid #607d8b}
.lat-box.b-llm {border-left:3px solid #5c6bc0}
.lat-box.b-tool{border-left:3px solid #ef6c00}
.lat-box.b-ctx {border-left:3px solid #546e7a}
.lat-lbl{font-size:10px;color:#555;text-transform:uppercase;
         letter-spacing:.06em;margin-bottom:4px}
.lat-val{font-size:22px;color:#ddd;font-weight:600}
.lat-pct{font-size:13px;color:#555}

/* ── Controls ── */
.ctrl{margin-bottom:10px;display:flex;gap:6px}
.btn{background:#1a1a1a;border:1px solid #2e2e2e;color:#888;
     padding:4px 12px;border-radius:4px;cursor:pointer;
     font-size:11px;font-family:inherit}
.btn:hover{background:#222;color:#bbb}

/* ── Cards ── */
.card{background:#141414;border:1px solid #222;border-radius:6px;margin:4px 0;overflow:hidden}
.c-user{border-left:3px solid #388e3c}
.c-llm {border-left:3px solid #3949ab}
.c-tool{border-left:3px solid #e65100}
.c-meta{border-left:3px solid #455a64}
.c-system{border-left:3px solid #8e6f00}

.chdr{display:flex;align-items:center;gap:10px;padding:8px 12px;
      list-style:none;user-select:none;cursor:pointer}
.chdr::-webkit-details-marker,.chdr::marker{display:none}
.chdr:hover{background:#1a1a1a}
.chdr-flat{cursor:default}
.chdr-flat:hover{background:transparent}

.arr{color:#2a2a2a;font-size:9px;width:10px;flex-shrink:0;
     transition:transform .12s;display:inline-block}
details[open]>.chdr>.arr{transform:rotate(90deg)}

.cbody{padding:10px 14px 14px 36px;border-top:1px solid #1c1c1c}

/* ── Header fields ── */
.badge{font-size:10px;font-weight:700;padding:2px 8px;border-radius:3px;
       min-width:46px;text-align:center;flex-shrink:0}
.b-user{background:#0a1a0a;color:#4caf50}
.b-llm {background:#0c0d1e;color:#7986cb}
.b-tool{background:#1c0a00;color:#ff9800}
.b-meta{background:#11181c;color:#78909c}
.b-system{background:#1c1600;color:#c8a040}

/* ── LLM iteration sub-blocks ── */
.blk{margin:10px 0;padding-left:10px;border-left:2px solid #222}
.blk-hdr{display:flex;align-items:center;gap:10px;margin-bottom:4px}
.blk-lbl{font-size:10px;font-weight:700;color:#7986cb;
         text-transform:uppercase;letter-spacing:.06em}

.snum{color:#2a2a2a;font-size:11px;min-width:30px;flex-shrink:0}
.ts  {color:#3a3a3a;font-size:11px;white-space:nowrap;flex-shrink:0}
.dur {color:#383838;font-size:11px;min-width:32px;text-align:right;flex-shrink:0}
.prev{color:#777;font-size:12px;white-space:nowrap;overflow:hidden;
      text-overflow:ellipsis;min-width:0;flex:1}
.tok {color:#2e3e2e;font-size:11px;margin-left:auto;white-space:nowrap;flex-shrink:0}

/* ── Detail sections ── */
.sec{margin:8px 0}
.sec-lbl{font-size:10px;color:#383838;text-transform:uppercase;
         letter-spacing:.06em;margin-bottom:3px}

/* ── Code / pre blocks ── */
.code{background:#0c0c0c;border:1px solid #1c1c1c;border-radius:4px;
      padding:8px 10px;white-space:pre-wrap;word-break:break-all;
      color:#999;font-size:11px;font-family:inherit;
      max-height:400px;overflow-y:auto;margin:0;display:block}
.code.thinking{color:#444;font-style:italic}
.code.code-err{border-color:#3a1212;color:#cf6666}
.desc-line{color:#555;font-size:11px;margin-bottom:3px}
.bg-tag{background:#1c1600;color:#c8a040;font-size:10px;
        padding:1px 5px;border-radius:3px;margin-left:6px}

/* ── Diff ── */
.diff-path {color:#555;font-size:11px;margin-bottom:3px}
.diff-block{font-size:11px;font-family:inherit;background:#0c0c0c;
            border:1px solid #1c1c1c;border-radius:4px;padding:6px;
            max-height:500px;overflow-y:auto}
.diff-empty{color:#333;font-size:11px}
.d-add{background:rgba(40,90,40,.25);color:#81c784;
       padding:0 2px;white-space:pre-wrap;word-break:break-all}
.d-del{background:rgba(90,40,40,.25);color:#e57373;
       padding:0 2px;white-space:pre-wrap;word-break:break-all}
.d-hdr{color:#4a6a8a;padding:0 2px;white-space:pre-wrap}
.d-ctx{color:#444;padding:0 2px;white-space:pre-wrap;word-break:break-all}

/* ── Footer ── */
.footer{color:#333;font-size:11px;margin-top:14px;padding:7px 12px;
        background:#111;border:1px solid #1c1c1c;border-radius:4px}
"""

HTML_TPL = """\
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>%%TITLE%% — %%SESSION_ID%%</title>
<style>%%CSS%%</style>
</head>
<body>

<div class="phdr">
  <h1>%%TITLE%%</h1>
  <div class="meta">
    <span>Session: <strong>%%SESSION_ID%%</strong></span>
    <span>Model: <strong>%%MODEL%%</strong></span>
    <span>Started: <strong>%%STARTED%%</strong></span>
    <span>LLM steps: <strong>%%N_LLM%%</strong></span>
    <span>Tool steps: <strong>%%N_TOOL%%</strong></span>
  </div>
  <div class="lat-row">
    <div class="lat-box b-e2e">
      <div class="lat-lbl">End-to-End</div>
      <div class="lat-val">%%E2E%%s</div>
    </div>
    <div class="lat-box b-llm">
      <div class="lat-lbl">LLM Total</div>
      <div class="lat-val">%%LLM_S%%s <span class="lat-pct">(%%LLM_PCT%%%)</span></div>
    </div>
    <div class="lat-box b-tool">
      <div class="lat-lbl">Tool Execution</div>
      <div class="lat-val">%%TOOL_S%%s <span class="lat-pct">(%%TOOL_PCT%%%)</span></div>
    </div>
    <div class="lat-box b-ctx">
      <div class="lat-lbl">Final Input Tokens</div>
      <div class="lat-val">%%FINAL_CTX_TOK%%</div>
    </div>
  </div>
</div>

<div class="ctrl">
  <button class="btn" onclick="document.querySelectorAll('details').forEach(d=>d.open=true)">Expand All</button>
  <button class="btn" onclick="document.querySelectorAll('details').forEach(d=>d.open=false)">Collapse All</button>
</div>

%%STEPS_HTML%%

<div class="footer">
  Tokens — in: %%TOK_IN%%  out: %%TOK_OUT%%  cache_read: %%TOK_CR%%
</div>
</body>
</html>
"""


def render_page(records: list, steps: list, lat: dict, title: str = 'Claude Code Trace') -> str:
    session_id = next((r.get('sessionId') or r.get('session_id')
                       for r in records if r.get('sessionId') or r.get('session_id')), '?')
    model = next((s.get('model', '?') for s in steps if s['kind'] == 'llm' and s.get('model')), '?')
    for r in records:                              # codex rollout: id/model live in payloads
        p = r.get('payload') if isinstance(r, dict) else None
        if not isinstance(p, dict):
            continue
        if r.get('type') == 'session_meta' and p.get('id'):
            session_id = p['id']
        if r.get('type') == 'turn_context' and p.get('model'):
            model = p['model']
    started = ms_to_hms(steps[0]['start_ms']) if steps else '?'

    n_llm = sum(1 for s in steps if s['kind'] == 'llm')
    n_tool = sum(1 for s in steps if s['kind'] == 'tool')
    e2e = lat.get('e2e_s', 0)
    llm_s = lat.get('llm_s', 0)
    tool_s = lat.get('tool_s', 0)
    llm_pct = round(100 * llm_s / e2e) if e2e > 0 else 0
    tool_pct = round(100 * tool_s / e2e) if e2e > 0 else 0

    total_in = sum(s.get('usage', {}).get('input_tokens', 0) for s in steps if s['kind'] == 'llm')
    total_out = sum(s.get('usage', {}).get('output_tokens', 0) for s in steps if s['kind'] == 'llm')
    total_cr = sum(s.get('usage', {}).get('cache_read_input_tokens', 0) for s in steps if s['kind'] == 'llm')

    last_llm = next((s for s in reversed(steps) if s['kind'] == 'llm'), None)
    if last_llm:
        u = last_llm.get('usage', {})
        final_ctx = (u.get('input_tokens', 0)
                     + u.get('cache_read_input_tokens', 0)
                     + u.get('cache_creation_input_tokens', 0))
    else:
        final_ctx = 0

    cards = []
    for idx, step in enumerate(steps, 1):
        kind = step['kind']
        if 'body_html' in step:        # codex rollout: one pre-rendered card per entry
            cards.append(make_card(kind, idx, step['start_ms'], step['end_ms'],
                                   step.get('preview', ''), step.get('badge2', ''),
                                   step['body_html']))
        elif kind == 'user':
            cards.append(render_user(step, idx))
        elif kind == 'llm':
            cards.append(render_llm(step, idx))
        elif kind == 'tool':
            cards.append(render_tool(step, idx))

    page = HTML_TPL
    subs = {
        '%%CSS%%': CSS,
        '%%TITLE%%': h(title),
        '%%SESSION_ID%%': h(session_id),
        '%%MODEL%%': h(model),
        '%%STARTED%%': h(started),
        '%%N_LLM%%': str(n_llm),
        '%%N_TOOL%%': str(n_tool),
        '%%E2E%%': str(e2e),
        '%%LLM_S%%': str(llm_s),
        '%%TOOL_S%%': str(tool_s),
        '%%LLM_PCT%%': str(llm_pct),
        '%%TOOL_PCT%%': str(tool_pct),
        '%%STEPS_HTML%%': '\n'.join(cards),
        '%%TOK_IN%%': str(total_in),
        '%%TOK_OUT%%': str(total_out),
        '%%TOK_CR%%': str(total_cr),
        '%%FINAL_CTX_TOK%%': f'{final_ctx:,}',
    }
    for placeholder, value in subs.items():
        page = page.replace(placeholder, value)
    return page


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description='Parse and visualize a Claude Code conversation trace JSONL.')
    parser.add_argument('trace_file', type=Path,
                        help='Path to .jsonl trace file')
    parser.add_argument('-o', '--output', type=Path, default=None,
                        help='Output HTML path (default: traces/<name>.html)')
    args = parser.parse_args()

    if not args.trace_file.is_file():
        print(f"Error: '{args.trace_file}' not found", file=sys.stderr)
        sys.exit(1)

    records = [json.loads(l)
               for l in args.trace_file.read_text().splitlines() if l.strip()]

    if is_codex_rollout(records):
        steps = build_steps_codex_rollout(records)
        lat = compute_latency_codex_rollout(records, steps)
        title = 'Codex Trace'
    elif is_codex_trace(records):
        steps = build_steps_codex(records)
        lat = compute_latency_codex(steps)
        title = 'Codex Trace'
    else:
        steps = build_steps(records)
        lat = compute_latency(steps)
        title = 'Claude Code Trace'

    # Print latency breakdown to stdout
    n_llm = sum(1 for s in steps if s['kind'] == 'llm')
    n_tool = sum(1 for s in steps if s['kind'] == 'tool')
    e2e = lat['e2e_s']
    llm_s = lat['llm_s']
    tool_s = lat['tool_s']
    llm_pct = round(100 * llm_s / e2e) if e2e > 0 else 0
    tool_pct = round(100 * tool_s / e2e) if e2e > 0 else 0

    print(f"{'─' * 40}")
    print(f"  LLM steps : {n_llm}")
    print(f"  Tool steps: {n_tool}")
    print(f"{'─' * 40}")
    print(f"  End-to-End     : {e2e}s")
    print(f"  LLM Total      : {llm_s}s  ({llm_pct}%)")
    print(f"  Tool Execution : {tool_s}s  ({tool_pct}%)")
    print(f"{'─' * 40}")

    page = render_page(records, steps, lat, title=title)

    out_dir = Path(__file__).parent / 'traces'
    out_dir.mkdir(exist_ok=True)
    out_path = args.output or (out_dir / args.trace_file.with_suffix('.html').name)
    out_path.write_text(page, encoding='utf-8')
    print(f"Written → {out_path}")


if __name__ == '__main__':
    main()
