#!/usr/bin/env python3
"""
Print a preview of each step in a run_claude.py trace JSONL file.
Usage: python visualize_trace.py <trace.jsonl>
       python visualize_trace.py traces/test_run_001.jsonl
"""
import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

# ANSI — disabled automatically when not a TTY
USE_COLOR = sys.stdout.isatty()

def _c(code):
    return code if USE_COLOR else ""

RESET   = _c("\033[0m")
BOLD    = _c("\033[1m")
DIM     = _c("\033[2m")
CYAN    = _c("\033[36m")
GREEN   = _c("\033[32m")
YELLOW  = _c("\033[33m")
RED     = _c("\033[31m")
BLUE    = _c("\033[34m")
MAGENTA = _c("\033[35m")
WHITE   = _c("\033[97m")


def styled(text, *codes):
    return "".join(codes) + str(text) + RESET


def time_str(iso: str) -> str:
    try:
        return datetime.fromisoformat(iso).strftime("%H:%M:%S.%f")[:12]
    except Exception:
        return (iso or "??")[:12]


def trunc(s, n=100) -> str:
    s = str(s).replace("\n", "↵ ").replace("\r", "")
    return s[:n] + "…" if len(s) > n else s


def token_summary(span: dict) -> str:
    parts = []
    if span.get("input_tokens"):   parts.append(f"in={span['input_tokens']}")
    if span.get("output_tokens"):  parts.append(f"out={span['output_tokens']}")
    cr = span.get("cache_read_tokens", 0)
    cc = span.get("cache_creation_tokens", 0)
    if cr: parts.append(f"cache_read={cr}")
    if cc: parts.append(f"cache_new={cc}")
    if span.get("ttft_ms"):        parts.append(f"ttft={span['ttft_ms']}ms")
    return "  ".join(parts)


def extract_text_from_content(content) -> str:
    """Pull text out of an API content block (string or list of blocks)."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return " ".join(b.get("text", "") for b in content if b.get("type") == "text")
    return ""


def print_span(span: dict, depth: int = 0, response_bodies: dict = None, request_bodies: dict = None):
    pad   = "    " * depth
    t     = time_str(span.get("startTime", ""))
    dur   = f"{span.get('durationMs', 0):.0f}ms"
    name  = span.get("name", "")

    if name == "claude_code.interaction":
        seq    = span.get("interaction.sequence", "")
        prompt = span.get("user_prompt", "<REDACTED>")
        print()
        print(styled(f"{t}  INTERACTION #{seq}", BOLD, CYAN) +
              styled(f"  {dur}", DIM))
        if prompt and prompt != "<REDACTED>":
            print(f"         {styled(chr(34) + trunc(prompt, 140) + chr(34), YELLOW)}")
        elif prompt == "<REDACTED>":
            print(f"         {styled('(prompt redacted — set OTEL_LOG_USER_PROMPTS=1)', DIM)}")

    elif name == "claude_code.llm_request":
        model   = span.get("model", "?")
        stop    = span.get("stop_reason", "")
        context = span.get("llm_request.context", "")
        tokens  = token_summary(span)
        print(f"{styled(t, DIM)}  {pad}{styled('LLM', BOLD, BLUE)}  "
              f"{styled(model, WHITE)}  {styled(dur, DIM)}"
              f"  stop={stop}  ctx={context}")
        if tokens:
            print(f"             {pad}  {styled(tokens, DIM)}")

        # Show last user message from request body
        req_id = span.get("request_id")
        if request_bodies and req_id and req_id in request_bodies:
            try:
                body = json.loads(request_bodies[req_id].get("body", "{}"))
                messages = body.get("messages", [])
                last_user = next((m for m in reversed(messages) if m.get("role") == "user"), None)
                if last_user:
                    text = extract_text_from_content(last_user.get("content", ""))
                    if text.strip():
                        print(f"             {pad}  {styled('user: ' + trunc(text, 120), DIM)}")
            except Exception:
                pass

        # Show assistant response text
        if response_bodies and req_id and req_id in response_bodies:
            try:
                body = json.loads(response_bodies[req_id].get("body", "{}"))
                text = extract_text_from_content(body.get("content", []))
                if text.strip():
                    print(f"             {pad}  {styled('asst: ' + trunc(text, 120), WHITE)}")
            except Exception:
                pass

    elif name == "claude_code.tool":
        tool = span.get("tool_name", "?")
        cmd  = (span.get("full_command") or span.get("file_path") or
                span.get("skill_name") or span.get("subagent_type") or "")
        print(f"{styled(t, DIM)}  {pad}{styled('TOOL', BOLD, MAGENTA)}  "
              f"{styled(tool, WHITE)}  {styled(dur, DIM)}")
        if cmd:
            print(f"             {pad}  {styled('$ ' + trunc(cmd, 120), DIM)}")
        for event in span.get("events", []):
            if event.get("name") == "tool.output":
                inp = event.get("tool_input", "")
                out = event.get("tool_output", "")
                if inp:
                    print(f"             {pad}  {styled('input:  ' + trunc(inp, 100), DIM)}")
                if out:
                    print(f"             {pad}  {styled('output: ' + trunc(out, 100), DIM)}")

    elif name == "claude_code.tool.blocked_on_user":
        decision = span.get("decision", "?")
        source   = span.get("source", "?")
        color    = GREEN if decision == "accept" else RED
        print(f"{styled(t, DIM)}  {pad}{styled('PERM', BOLD)}  "
              f"{styled(decision, color)}  ({source})  wait={dur}")

    elif name == "claude_code.tool.execution":
        success = span.get("success", False)
        icon    = styled("✓", GREEN) if success else styled("✗", RED)
        err     = f"  {styled(span['error'], RED)}" if not success and span.get("error") else ""
        print(f"{styled(t, DIM)}  {pad}{icon}  exec {styled(dur, DIM)}{err}")

    elif name == "claude_code.llm_request" or name.startswith("claude_code."):
        # Catch-all for any other span types
        print(f"{styled(t, DIM)}  {pad}{styled(name, DIM)}  {styled(dur, DIM)}")


def print_log(log: dict):
    event = log.get("event.name", log.get("body", ""))
    t = time_str(log.get("time", ""))

    if event == "api_request_body":
        body_str = log.get("body", "")
        try:
            body = json.loads(body_str) if isinstance(body_str, str) else body_str
            messages = body.get("messages", [])
            last_user = next(
                (m for m in reversed(messages) if m.get("role") == "user"), None
            )
            content_preview = ""
            if last_user:
                content = last_user.get("content", "")
                if isinstance(content, list):
                    text_parts = [b.get("text", "") for b in content if b.get("type") == "text"]
                    content_preview = " ".join(text_parts)
                else:
                    content_preview = str(content)
            print(f"{styled(t, DIM)}  {styled('API REQUEST', DIM)}  "
                  f"{len(messages)} messages  "
                  f"last_user: {styled(trunc(content_preview, 80), DIM)}")
        except Exception:
            print(f"{styled(t, DIM)}  {styled('API REQUEST', DIM)}  (parse error)")

    elif event == "api_response_body":
        body_str = log.get("body", "")
        try:
            body = json.loads(body_str) if isinstance(body_str, str) else body_str
            content = body.get("content", [])
            text_parts = [b.get("text", "") for b in content if b.get("type") == "text"]
            stop = body.get("stop_reason", "")
            print(f"{styled(t, DIM)}  {styled('API RESPONSE', DIM)}  "
                  f"stop={stop}  "
                  f"{styled(trunc(' '.join(text_parts), 100), DIM)}")
        except Exception:
            print(f"{styled(t, DIM)}  {styled('API RESPONSE', DIM)}  (parse error)")


def print_tree(span_id: str, spans: dict, depth: int = 0,
               response_bodies: dict = None, request_bodies: dict = None):
    span = spans.get(span_id)
    if not span:
        return
    print_span(span, depth, response_bodies=response_bodies, request_bodies=request_bodies)
    children = sorted(
        [s for s in spans.values() if s.get("parentSpanId") == span_id],
        key=lambda s: s.get("startTime", "")
    )
    for child in children:
        print_tree(child["spanId"], spans, depth + 1,
                   response_bodies=response_bodies, request_bodies=request_bodies)


def main():
    parser = argparse.ArgumentParser(description="Visualize a run_claude trace JSONL file.")
    parser.add_argument("trace_file", type=Path, help="Path to trace JSONL file")
    parser.add_argument("--with-api-bodies", action="store_true",
                        help="Also show api_request_body / api_response_body log events")
    args = parser.parse_args()

    if not args.trace_file.is_file():
        print(f"Error: '{args.trace_file}' not found", file=sys.stderr)
        sys.exit(1)

    lines = [json.loads(l) for l in args.trace_file.read_text().splitlines() if l.strip()]
    if not lines:
        print("Empty trace file.")
        sys.exit(0)

    meta   = lines[0] if lines[0].get("recordType") == "metadata" else {}
    spans  = {r["spanId"]: r for r in lines if r.get("recordType") == "span" and "spanId" in r}
    logs   = [r for r in lines if r.get("recordType") == "log"]

    # Index log events by request_id for fast lookup when printing LLM spans
    response_bodies = {
        r["request_id"]: r for r in logs
        if r.get("event.name") == "api_response_body" and r.get("request_id")
    }
    request_bodies = {
        r["request_id"]: r for r in logs
        if r.get("event.name") == "api_request_body" and r.get("request_id")
    }

    # ── Header ──────────────────────────────────────────────────────────────
    W = 64
    print(styled("━" * W, CYAN))
    print(f"  {styled('RUN', BOLD)}  {styled(meta.get('run_name', '?'), BOLD, WHITE)}"
          f"  │  model={meta.get('model', '?')}"
          f"  │  {meta.get('duration_s', '?')}s"
          f"  │  exit={meta.get('exit_code', '?')}")
    print(f"  {styled('Session', DIM)}  {meta.get('session_id', '?')}")
    print(f"  {styled('Started', DIM)}  {meta.get('start_time', '?')}")
    print(f"  {styled('Folder', DIM)}   {meta.get('folder', '?')}")
    print(f"  {styled('Prompt', DIM)}   {trunc(meta.get('prompt', '?'), 100)}")
    print(styled("━" * W, CYAN))

    # ── Span tree ───────────────────────────────────────────────────────────
    roots = sorted(
        [s for s in spans.values()
         if not s.get("parentSpanId") or s["parentSpanId"] not in spans],
        key=lambda s: s.get("startTime", "")
    )
    for root in roots:
        print_tree(root["spanId"], spans,
                   response_bodies=response_bodies, request_bodies=request_bodies)

    # ── API bodies (optional) ────────────────────────────────────────────────
    if args.with_api_bodies:
        api_logs = [l for l in logs if l.get("event.name") in ("api_request_body", "api_response_body")]
        if api_logs:
            print(f"\n{styled('── API bodies ' + '─' * (W - 14), DIM)}")
            for log in sorted(api_logs, key=lambda l: l.get("time", "")):
                print_log(log)

    # ── Summary ──────────────────────────────────────────────────────────────
    llm_spans   = [s for s in spans.values() if s.get("name") == "claude_code.llm_request"]
    tool_spans  = [s for s in spans.values() if s.get("name") == "claude_code.tool"]
    total_in    = sum(s.get("input_tokens", 0) for s in llm_spans)
    total_out   = sum(s.get("output_tokens", 0) for s in llm_spans)
    total_cache = sum(s.get("cache_read_tokens", 0) for s in llm_spans)
    print(f"\n{styled('━' * W, DIM)}")
    print(f"  {len(spans)} spans  {len(logs)} log events"
          f"  │  {len(llm_spans)} LLM calls  {len(tool_spans)} tool calls"
          f"  │  tokens in={total_in} out={total_out} cache={total_cache}")


if __name__ == "__main__":
    main()
