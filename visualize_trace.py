#!/usr/bin/env python3
"""
Visualize a run_claude.py trace JSONL file as an interactive HTML page.
Steps (USER, LLM, TOOL) are shown as a flat list sorted by start timestamp.
Usage: python visualize_trace.py <trace.jsonl> [-o output.html]
"""
import argparse
import difflib
import json
import sys
import html as _html
from datetime import datetime, timedelta
from pathlib import Path


def h(s) -> str:
    return _html.escape(str(s))


def time_str(iso: str) -> str:
    try:
        return datetime.fromisoformat(iso).strftime("%H:%M:%S.%f")[:12]
    except Exception:
        return (iso or "??")[:12]


def end_time_str(span: dict) -> str:
    try:
        start = datetime.fromisoformat(span.get("startTime", ""))
        return (start + timedelta(milliseconds=span.get("durationMs", 0))).strftime("%H:%M:%S.%f")[:12]
    except Exception:
        return "??:??:??.???"


def format_duration(ms: float) -> str:
    if ms < 1000:
        return f"{ms:.0f}ms"
    elif ms < 60000:
        return f"{ms / 1000:.1f}s"
    else:
        return f"{ms / 60000:.1f}min"


def tool_call_to_text(name: str, input_dict: dict) -> str:
    """Convert a tool call name + input dict to human-readable text (no truncation)."""
    if name == "Bash":
        cmd = input_dict.get("command", "")
        desc = input_dict.get("description", "")
        out = f"Bash: {cmd}"
        if desc:
            out += f"\n  # {desc}"
        return out
    if name == "Read":
        return f"Read: {input_dict.get('file_path', '')}"
    if name == "Write":
        path = input_dict.get("file_path", "")
        content = input_dict.get("content", "")
        return f"Write: {path}\n{content}"
    if name == "Edit":
        path = input_dict.get("file_path", "")
        old = input_dict.get("old_string", "")
        new = input_dict.get("new_string", "")
        return f"Edit: {path}\n--- old\n{old}\n+++ new\n{new}"
    if name == "Agent":
        desc = input_dict.get("description", "")
        prompt = input_dict.get("prompt", "")
        subagent = input_dict.get("subagent_type", "")
        header = f"Agent({desc})" + (f" [{subagent}]" if subagent else "")
        return f"{header}:\n{prompt}"
    if name == "WebSearch":
        return f"WebSearch: {input_dict.get('query', '')}"
    if name == "WebFetch":
        return f"WebFetch: {input_dict.get('url', '')}"
    if name == "Grep":
        pattern = input_dict.get("pattern", "")
        path = input_dict.get("path", "")
        return f"Grep: {pattern!r} in {path}"
    # Generic fallback — show all key=value pairs in full
    parts = [f"{name}:"]
    for k, v in input_dict.items():
        parts.append(f"  {k} = {v}")
    return "\n".join(parts)


def detail_section(label: str, content: str) -> str:
    return (
        f'<div class="ds">'
        f'<div class="dl">{h(label)}</div>'
        f'<pre class="dc">{h(content)}</pre>'
        f'</div>'
    )


def detail_section_raw(label: str, inner_html: str) -> str:
    return (
        f'<div class="ds">'
        f'<div class="dl">{h(label)}</div>'
        f'<div class="dc">{inner_html}</div>'
        f'</div>'
    )


def _diff_line_html(line: str) -> str:
    if line.startswith("+"):
        return f'<div class="dl-add">{h(line)}</div>'
    if line.startswith("-"):
        return f'<div class="dl-del">{h(line)}</div>'
    if line.startswith("@@"):
        return f'<div class="dl-hdr">{h(line)}</div>'
    return f'<div class="dl-ctx">{h(line)}</div>'


def render_diff_from_hunks(diff_json: str) -> str:
    """Render Edit tool's diff JSON (array of unified-diff hunks) as colored HTML."""
    try:
        hunks = json.loads(diff_json)
    except Exception:
        return f'<pre style="margin:0">{h(diff_json)}</pre>'
    parts = ['<div class="diff-block">']
    for hunk in hunks:
        os_, oc = hunk.get("oldStart", 0), hunk.get("oldLines", 0)
        ns_, nc = hunk.get("newStart", 0), hunk.get("newLines", 0)
        parts.append(f'<div class="dl-hdr">@@ -{os_},{oc} +{ns_},{nc} @@</div>')
        for line in hunk.get("lines", []):
            parts.append(_diff_line_html(line))
    parts.append("</div>")
    return "\n".join(parts)


def render_edit_input_html(path: str, old: str, new: str) -> str:
    """Render Edit old→new strings as a colored unified diff using difflib."""
    old_lines = old.splitlines(keepends=True)
    new_lines = new.splitlines(keepends=True)
    diff = list(difflib.unified_diff(old_lines, new_lines, lineterm=""))
    parts = [f'<div class="diff-path">{h(path)}</div>', '<div class="diff-block">']
    for line in diff[2:]:          # skip the --- +++ file header
        parts.append(_diff_line_html(line))
    parts.append("</div>")
    return "\n".join(parts)


def _try_pretty_json(text: str) -> str:
    """Return pretty-printed JSON if text is valid JSON, else return text unchanged."""
    stripped = text.strip()
    if stripped and stripped[0] in ("{", "["):
        try:
            return json.dumps(json.loads(stripped), indent=2, ensure_ascii=False)
        except Exception:
            pass
    return text


def render_user_step(span: dict) -> tuple[str, str]:
    """Return (preview, details_html)."""
    prompt = span.get("user_prompt", "")
    if prompt == "<REDACTED>":
        return "(redacted — set OTEL_LOG_USER_PROMPTS=1)", detail_section("User Message", "(redacted)")
    if prompt:
        return prompt.replace("\n", " ")[:120], detail_section("User Message", prompt)
    return "(empty)", ""


def render_llm_step(span: dict, response_bodies: dict) -> tuple[str, str, str]:
    """Return (preview, tok_str, details_html)."""
    req_id = span.get("request_id")
    assistant_text = ""
    tc_names: list[str] = []
    tc_html_items: list[str] = []   # one HTML snippet per tool call

    if response_bodies and req_id and req_id in response_bodies:
        try:
            body = json.loads(response_bodies[req_id].get("body", "{}"))
            text_parts = []
            for blk in body.get("content", []):
                if blk.get("type") == "text":
                    text_parts.append(blk.get("text", ""))
                elif blk.get("type") == "tool_use":
                    name = blk.get("name", "?")
                    inp  = blk.get("input", {})
                    tc_names.append(name)
                    if name == "Edit":
                        tc_html_items.append(render_edit_input_html(
                            inp.get("file_path", ""), inp.get("old_string", ""), inp.get("new_string", "")
                        ))
                    else:
                        tc_html_items.append(f'<pre class="tc-pre">{h(tool_call_to_text(name, inp))}</pre>')
            assistant_text = "\n".join(text_parts)
        except Exception:
            pass

    if assistant_text:
        preview = assistant_text.replace("\n", " ")[:120]
    elif tc_names:
        preview = f"[{len(tc_names)} tool call(s): {', '.join(tc_names)}]"
    else:
        stop = span.get("stop_reason", "")
        preview = f"stop={stop}" if stop else "(no content)"

    details_parts = []
    if assistant_text:
        details_parts.append(detail_section("Assistant Message", assistant_text))
    if tc_html_items:
        combined = "\n".join(
            f'<div class="tc-item"><div class="tc-name">{h(n)}</div>{body}</div>'
            for n, body in zip(tc_names, tc_html_items)
        )
        details_parts.append(detail_section_raw(f"Tool Calls ({len(tc_names)})", combined))

    tok = []
    if span.get("input_tokens"):             tok.append(f"in={span['input_tokens']}")
    if span.get("output_tokens"):            tok.append(f"out={span['output_tokens']}")
    if span.get("cache_read_tokens", 0):     tok.append(f"cache_read={span['cache_read_tokens']}")
    if span.get("cache_creation_tokens", 0): tok.append(f"cache_new={span['cache_creation_tokens']}")

    return preview, "  ".join(tok), "\n".join(details_parts)


_SKIP_SPAN_KEYS = frozenset({
    "recordType", "name", "traceId", "spanId", "parentSpanId",
    "startTime", "endTime", "durationMs", "user.id", "span.type",
    "duration_ms", "events", "tool_name",
})


def render_tool_step(span: dict) -> tuple[str, str]:
    """Return (preview, details_html).

    Tool command comes from span-level fields; tool output comes from the
    tool.output event whose result field varies by tool type:
      Bash  → event["output"]
      Read  → event["content"]
      Write → event["content"]  (content written; shown as part of command)
      Edit  → event["diff"]
      other → first non-empty of output/content/diff/result
    """
    tool = span.get("tool_name", "?")
    event = next((e for e in span.get("events", []) if e.get("name") == "tool.output"), {})

    # ── Tool Command (what was requested) ───────────────────────────────────
    if tool == "Bash":
        cmd = span.get("full_command", "")
        desc = ""  # description not stored at span level
        tool_cmd = f"Bash: {cmd}" + (f"\n  # {desc}" if desc else "")
    elif tool == "Read":
        tool_cmd = f"Read: {span.get('file_path', '')}"
    elif tool == "Write":
        fp = span.get("file_path", "")
        content = event.get("content", "")
        tool_cmd = f"Write: {fp}\n{content}"
    elif tool == "Edit":
        tool_cmd = f"Edit: {span.get('file_path', '')}"
    else:
        extras = {k: v for k, v in span.items() if k not in _SKIP_SPAN_KEYS}
        if extras:
            parts = [f"{tool}:"]
            parts += [f"  {k} = {v}" for k, v in extras.items()]
            tool_cmd = "\n".join(parts)
        else:
            tool_cmd = tool

    # ── Tool Output (execution result) ──────────────────────────────────────
    preview = tool_cmd.replace("\n", " ")[:120]
    details_parts = []

    if tool_cmd:
        details_parts.append(detail_section("Tool Command", tool_cmd))

    if tool == "Edit":
        diff_raw = event.get("diff", "")
        if diff_raw:
            details_parts.append(detail_section_raw("Edit Diff", render_diff_from_hunks(diff_raw)))
    elif tool == "Write":
        pass  # content already shown in Tool Command
    else:
        raw = ""
        if tool == "Bash":
            raw = event.get("output", "")
        elif tool == "Read":
            raw = event.get("content", "")
        else:
            raw = next((str(event[f]) for f in ("output", "content", "result") if event.get(f)), "")
        if raw:
            details_parts.append(detail_section("Tool Output", _try_pretty_json(raw)))

    return preview, "\n".join(details_parts)


_STEP_NAMES = {
    "claude_code.interaction": "USER",
    "claude_code.llm_request": "LLM",
    "claude_code.tool":        "TOOL",
}
_BADGE_CLASS = {"USER": "bu", "LLM": "bl", "TOOL": "bt"}


_CARD_CLASS = {"USER": "c-user", "LLM": "c-llm", "TOOL": "c-tool"}


def render_step(span: dict, step_type: str, response_bodies: dict) -> str:
    start = time_str(span.get("startTime", ""))
    end   = end_time_str(span)
    dur   = format_duration(span.get("durationMs", 0))
    bc    = _BADGE_CLASS.get(step_type, "bo")
    cc    = _CARD_CLASS.get(step_type, "")

    tok_span = ""
    if step_type == "USER":
        preview, details_html = render_user_step(span)
    elif step_type == "LLM":
        preview, tok_str, details_html = render_llm_step(span, response_bodies)
        if tok_str:
            tok_span = f'<span class="tok">{h(tok_str)}</span>'
    elif step_type == "TOOL":
        preview, details_html = render_tool_step(span)
    else:
        return ""

    hdr_content = (
        f'<span class="badge {bc}">{h(step_type)}</span>'
        f'<span class="ts">{h(start)} → {h(end)}</span>'
        f'<span class="dur">{h(dur)}</span>'
        f'<span class="sm">{h(preview)}</span>'
        f'{tok_span}'
    )

    if details_html.strip():
        return (
            f'<div class="card {cc}">'
            f'<details>'
            f'<summary class="card-hdr"><span class="ti">▶</span>{hdr_content}</summary>'
            f'<div class="card-body">{details_html}</div>'
            f'</details>'
            f'</div>'
        )
    else:
        return (
            f'<div class="card {cc}">'
            f'<div class="card-hdr card-flat"><span class="ti"></span>{hdr_content}</div>'
            f'</div>'
        )


def render_steps(spans: dict, response_bodies: dict) -> str:
    steps = [
        (span, _STEP_NAMES[span["name"]])
        for span in spans.values()
        if span.get("name") in _STEP_NAMES
    ]
    steps.sort(key=lambda x: x[0].get("startTime", ""))
    return "\n".join(render_step(span, stype, response_bodies) for span, stype in steps)


CSS = """
* { box-sizing: border-box; }
body { font-family: 'JetBrains Mono', 'Fira Code', 'Cascadia Code', monospace;
       background: #141414; color: #d4d4d4; margin: 0; padding: 16px; font-size: 13px; }

/* page header */
.hdr { background: #1e1e1e; border: 1px solid #2d2d2d; border-radius: 6px;
        padding: 12px 16px; margin-bottom: 12px; }
.hdr h1 { margin: 0 0 8px; color: #4fc3f7; font-size: 15px; }
.hdr-meta { display: flex; gap: 20px; flex-wrap: wrap; color: #666; font-size: 12px; }
.hdr-meta .v { color: #bbb; }
.hdr-prompt { margin-top: 6px; color: #888; font-size: 12px; }

.ctrl { margin-bottom: 10px; display: flex; gap: 6px; }
.btn { background: #252525; border: 1px solid #383838; color: #aaa; padding: 3px 10px;
       border-radius: 4px; cursor: pointer; font-size: 11px; font-family: inherit; }
.btn:hover { background: #2d2d2d; }

/* cards */
.card { background: #1c1c1c; border: 1px solid #2d2d2d; border-radius: 6px;
         margin: 5px 0; overflow: hidden; }
.c-user { border-left: 3px solid #80cfa0; }
.c-llm  { border-left: 3px solid #7986cb; }
.c-tool { border-left: 3px solid #ce93d8; }

.card-hdr { display: flex; align-items: center; gap: 10px; padding: 8px 12px;
             list-style: none; user-select: none; }
.card-hdr::-webkit-details-marker, .card-hdr::marker { display: none; }
details > .card-hdr { cursor: pointer; }
details > .card-hdr:hover { background: #222; }

.ti { color: #444; font-size: 9px; width: 10px; flex-shrink: 0;
       transition: transform 0.12s; display: inline-block; }
details[open] > .card-hdr > .ti { transform: rotate(90deg); }

.card-body { padding: 8px 14px 12px 34px; border-top: 1px solid #252525; }

/* header fields */
.badge { font-size: 10px; font-weight: bold; padding: 2px 7px; border-radius: 3px;
          min-width: 52px; text-align: center; flex-shrink: 0; }
.bu { background: #0d2010; color: #80cfa0; }
.bl { background: #141830; color: #7986cb; }
.bt { background: #1e1028; color: #ce93d8; }
.bo { background: #1e1e1e; color: #666; }

.ts  { color: #555; font-size: 11px; white-space: nowrap; flex-shrink: 0; }
.dur { color: #484848; font-size: 11px; white-space: nowrap; min-width: 52px; flex-shrink: 0; }
.sm  { color: #999; font-size: 12px; white-space: nowrap; overflow: hidden;
        text-overflow: ellipsis; min-width: 0; flex: 1; }
.tok { color: #4a5a4a; font-size: 11px; margin-left: auto; white-space: nowrap; flex-shrink: 0; }

/* detail sections inside card body */
.ds { margin: 6px 0; }
.dl { font-size: 10px; color: #555; text-transform: uppercase; letter-spacing: .05em;
       margin-bottom: 3px; }
.dc { background: #161616; border: 1px solid #252525; border-radius: 4px; padding: 7px 10px;
       margin: 0; white-space: pre-wrap; word-break: break-all; color: #aaa; font-size: 11px;
       max-height: 400px; overflow-y: auto; }

/* diff rendering */
.diff-path { color: #888; font-size: 11px; margin-bottom: 4px; }
.diff-block { font-size: 11px; font-family: inherit; }
.dl-hdr { color: #5c7a9e; padding: 2px 0; white-space: pre-wrap; }
.dl-add { background: rgba(50,130,50,.22); color: #81c784; padding: 0 2px;
           white-space: pre-wrap; word-break: break-all; }
.dl-del { background: rgba(130,50,50,.22); color: #e57373; padding: 0 2px;
           white-space: pre-wrap; word-break: break-all; }
.dl-ctx { color: #666; padding: 0 2px; white-space: pre-wrap; word-break: break-all; }

/* tool calls inside LLM step */
.tc-item { margin: 6px 0 10px; }
.tc-name { font-size: 10px; color: #7986cb; margin-bottom: 4px; }
.tc-pre  { margin: 0; white-space: pre-wrap; word-break: break-all;
            color: #aaa; font-size: 11px; font-family: inherit; }

.sumbar { background: #181e18; border: 1px solid #222d22; border-radius: 4px;
           padding: 7px 14px; margin-top: 14px; color: #666; font-size: 12px; }
"""

HTML_TMPL = """\
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>Trace: {run_name}</title>
<style>{css}</style>
</head>
<body>

<div class="hdr">
  <h1>Trace: {run_name}</h1>
  <div class="hdr-meta">
    <span>Model: <span class="v">{model}</span></span>
    <span>Duration: <span class="v">{duration_s}s</span></span>
    <span>Exit: <span class="v">{exit_code}</span></span>
    <span>Started: <span class="v">{start_time}</span></span>
    <span>Session: <span class="v">{session_id}</span></span>
    <span>Folder: <span class="v">{folder}</span></span>
  </div>
  <div class="hdr-prompt">Prompt: {prompt_preview}</div>
</div>

<div class="ctrl">
  <button class="btn" onclick="document.querySelectorAll('details').forEach(d=>d.open=true)">Expand all</button>
  <button class="btn" onclick="document.querySelectorAll('details').forEach(d=>d.open=false)">Collapse all</button>
</div>

{body}

<div class="sumbar">{summary}</div>
</body>
</html>
"""


def main():
    parser = argparse.ArgumentParser(description="Visualize a run_claude trace as HTML.")
    parser.add_argument("trace_file", type=Path, help="Path to trace JSONL file")
    parser.add_argument("-o", "--output", type=Path, default=None,
                        help="Output HTML file (default: traces/<name>.html)")
    args = parser.parse_args()

    if not args.trace_file.is_file():
        print(f"Error: '{args.trace_file}' not found", file=sys.stderr)
        sys.exit(1)

    lines = [json.loads(l) for l in args.trace_file.read_text().splitlines() if l.strip()]
    if not lines:
        print("Empty trace file.", file=sys.stderr)
        sys.exit(0)

    meta  = lines[0] if lines[0].get("recordType") == "metadata" else {}
    spans = {r["spanId"]: r for r in lines if r.get("recordType") == "span" and "spanId" in r}
    logs  = [r for r in lines if r.get("recordType") == "log"]

    response_bodies = {
        r["request_id"]: r for r in logs
        if r.get("event.name") == "api_response_body" and r.get("request_id")
    }

    body_html = render_steps(spans, response_bodies)

    llm_spans  = [s for s in spans.values() if s.get("name") == "claude_code.llm_request"]
    tool_spans = [s for s in spans.values() if s.get("name") == "claude_code.tool"]
    total_in   = sum(s.get("input_tokens", 0)      for s in llm_spans)
    total_out  = sum(s.get("output_tokens", 0)     for s in llm_spans)
    total_cache= sum(s.get("cache_read_tokens", 0) for s in llm_spans)
    summary = (f"{len(llm_spans)} LLM steps  {len(tool_spans)} tool steps  │  "
               f"tokens in={total_in} out={total_out} cache_read={total_cache}")

    run_name = meta.get("run_name", args.trace_file.stem)
    page = HTML_TMPL.format(
        css=CSS,
        run_name=h(run_name),
        model=h(meta.get("model", "?")),
        duration_s=h(meta.get("duration_s", "?")),
        exit_code=h(meta.get("exit_code", "?")),
        start_time=h(meta.get("start_time", "?")),
        session_id=h(meta.get("session_id", "?")),
        folder=h(meta.get("folder", "?")),
        prompt_preview=h(str(meta.get("prompt", ""))[:200]),
        body=body_html,
        summary=h(summary),
    )

    VIS_DIR = Path("/home/ruiying/ParallelAgents/traces")
    VIS_DIR.mkdir(exist_ok=True)
    out_path = args.output or (VIS_DIR / args.trace_file.with_suffix(".html").name)
    out_path.write_text(page)
    print(f"Written → {out_path}")


if __name__ == "__main__":
    main()
