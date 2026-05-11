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
    return f"{max(0, round(ms / 1000))}s"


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
    label = {'user': 'USER', 'llm': 'LLM', 'tool': 'TOOL'}.get(kind, kind.upper())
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
<title>Trace — %%SESSION_ID%%</title>
<style>%%CSS%%</style>
</head>
<body>

<div class="phdr">
  <h1>Claude Code Trace</h1>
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


def render_page(records: list, steps: list, lat: dict) -> str:
    session_id = next((r.get('sessionId', '') for r in records if r.get('sessionId')), '?')
    model = next((s.get('model', '?') for s in steps if s['kind'] == 'llm'), '?')
    started = ms_to_hms(steps[0]['start_ms']) if steps else '?'

    n_llm = sum(1 for s in steps if s['kind'] == 'llm')
    n_tool = sum(1 for s in steps if s['kind'] == 'tool')
    e2e = lat.get('e2e_s', 0)
    llm_s = lat.get('llm_s', 0)
    tool_s = lat.get('tool_s', 0)
    llm_pct = round(100 * llm_s / e2e) if e2e > 0 else 0
    tool_pct = 100 - llm_pct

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
        if kind == 'user':
            cards.append(render_user(step, idx))
        elif kind == 'llm':
            cards.append(render_llm(step, idx))
        elif kind == 'tool':
            cards.append(render_tool(step, idx))

    page = HTML_TPL
    subs = {
        '%%CSS%%': CSS,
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

    steps = build_steps(records)
    lat = compute_latency(steps)

    # Print latency breakdown to stdout
    n_llm = sum(1 for s in steps if s['kind'] == 'llm')
    n_tool = sum(1 for s in steps if s['kind'] == 'tool')
    e2e = lat['e2e_s']
    llm_s = lat['llm_s']
    tool_s = lat['tool_s']
    llm_pct = round(100 * llm_s / e2e) if e2e > 0 else 0
    tool_pct = 100 - llm_pct

    print(f"{'─' * 40}")
    print(f"  LLM steps : {n_llm}")
    print(f"  Tool steps: {n_tool}")
    print(f"{'─' * 40}")
    print(f"  End-to-End     : {e2e}s")
    print(f"  LLM Total      : {llm_s}s  ({llm_pct}%)")
    print(f"  Tool Execution : {tool_s}s  ({tool_pct}%)")
    print(f"{'─' * 40}")

    page = render_page(records, steps, lat)

    out_dir = Path(__file__).parent / 'traces'
    out_dir.mkdir(exist_ok=True)
    out_path = args.output or (out_dir / args.trace_file.with_suffix('.html').name)
    out_path.write_text(page, encoding='utf-8')
    print(f"Written → {out_path}")


if __name__ == '__main__':
    main()
