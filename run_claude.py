#!/usr/bin/env python3
"""
Run Claude Code non-interactively and capture the full trace + logs as a JSONL file.
Usage: python run_claude.py <folder> <prompt_file> --name <run_name>
Trace written to: ~/ParallelAgents/traces/<run_name>.jsonl

Each line in the JSONL is one record with a "recordType" field:
  "span"  — a trace span (interaction, llm_request, tool, tool.execution, etc.)
  "log"   — a log event (user_prompt, api_request, tool_result, api_request_body, etc.)
"""
import argparse
import json
import os
import socket
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

TRACES_DIR = Path(__file__).parent / "traces"
FLUSH_WAIT_SECS = 7

# Fields that belong only in metadata (OTLP resource-level, same for every record)
RESOURCE_FIELDS = frozenset({
    "host.arch", "os.type", "os.version", "service.name", "service.version",
    "wsl.version", "terminal.type", "session.id",
})

# Fields that must never be logged anywhere (privacy / security)
UNSAFE_FIELDS = frozenset({
    "organization.id", "user.email", "user.account_uuid", "user.account_id",
})


def find_free_port() -> int:
    with socket.socket() as s:
        s.bind(("localhost", 0))
        return s.getsockname()[1]


def ns_to_iso(ns_str: str) -> str:
    try:
        return datetime.fromtimestamp(int(ns_str) / 1e9, tz=timezone.utc).isoformat()
    except Exception:
        return ""


def extract_value(v: dict):
    for key in ("stringValue", "intValue", "doubleValue", "boolValue", "arrayValue"):
        if key in v:
            val = v[key]
            if key == "intValue":
                return int(val)
            if key == "doubleValue":
                return float(val)
            if key == "arrayValue":
                return [extract_value(item) for item in val.get("values", [])]
            return val
    return None


def parse_attrs(attrs: list) -> dict:
    return {a["key"]: extract_value(a["value"]) for a in (attrs or [])}


def parse_body(body: dict):
    """Extract value from an OTLP AnyValue body."""
    return extract_value(body) if body else None


def make_handler(records: list, resource_info: dict):
    class OTLPHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path == "/v1/traces":
                self._handle_traces()
            elif self.path == "/v1/logs":
                self._handle_logs()
            else:
                self.send_response(404)
                self.end_headers()

        def _read_json(self):
            length = int(self.headers.get("Content-Length", 0))
            return json.loads(self.rfile.read(length))

        def _ok(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b"{}")

        def _handle_traces(self):
            try:
                data = self._read_json()
                for rs in data.get("resourceSpans", []):
                    resource_attrs = parse_attrs(rs.get("resource", {}).get("attributes", []))
                    if not resource_info:
                        resource_info.update({
                            k: v for k, v in resource_attrs.items()
                            if k not in UNSAFE_FIELDS
                        })
                    for ss in rs.get("scopeSpans", []):
                        for span in ss.get("spans", []):
                            start_ns = span.get("startTimeUnixNano", "0")
                            end_ns = span.get("endTimeUnixNano", "0")
                            span_attrs = {
                                k: v for k, v in parse_attrs(span.get("attributes", [])).items()
                                if k not in RESOURCE_FIELDS and k not in UNSAFE_FIELDS
                            }
                            # Capture span events (e.g. tool.output from OTEL_LOG_TOOL_CONTENT)
                            events = [
                                {
                                    "name": e.get("name"),
                                    "time": ns_to_iso(e.get("timeUnixNano", "0")),
                                    **parse_attrs(e.get("attributes", [])),
                                }
                                for e in span.get("events", [])
                            ]
                            record = {
                                "recordType": "span",
                                "name": span.get("name"),
                                "traceId": span.get("traceId"),
                                "spanId": span.get("spanId"),
                                "parentSpanId": span.get("parentSpanId", ""),
                                "startTime": ns_to_iso(start_ns),
                                "endTime": ns_to_iso(end_ns),
                                "durationMs": round((int(end_ns) - int(start_ns)) / 1e6, 2),
                                **span_attrs,
                            }
                            if events:
                                record["events"] = events
                            records.append(record)
                self._ok()
            except Exception as e:
                self.send_response(500)
                self.end_headers()
                self.wfile.write(str(e).encode())

        def _handle_logs(self):
            try:
                data = self._read_json()
                for rl in data.get("resourceLogs", []):
                    resource_attrs = parse_attrs(rl.get("resource", {}).get("attributes", []))
                    if not resource_info:
                        resource_info.update({
                            k: v for k, v in resource_attrs.items()
                            if k not in UNSAFE_FIELDS
                        })
                    for sl in rl.get("scopeLogs", []):
                        for lr in sl.get("logRecords", []):
                            log_attrs = {
                                k: v for k, v in parse_attrs(lr.get("attributes", [])).items()
                                if k not in RESOURCE_FIELDS and k not in UNSAFE_FIELDS
                            }
                            record = {
                                "recordType": "log",
                                "time": ns_to_iso(lr.get("timeUnixNano", "0")),
                                "body": parse_body(lr.get("body", {})),
                                **log_attrs,
                            }
                            records.append(record)
                self._ok()
            except Exception as e:
                self.send_response(500)
                self.end_headers()
                self.wfile.write(str(e).encode())

        def log_message(self, fmt, *args):
            pass

    return OTLPHandler


def main():
    parser = argparse.ArgumentParser(description="Run Claude Code and capture full trace.")
    parser.add_argument("folder", type=Path, help="Project directory to run Claude Code in (must contain task.md)")
    parser.add_argument("--name", required=True, help="Run name (used as trace filename)")
    parser.add_argument("--model", default="sonnet", help="Model to use (e.g. sonnet, opus, haiku, claude-sonnet-4-6)")
    parser.add_argument("--python-only", action="store_true", help="Restrict Claude to only write and execute Python code")
    args = parser.parse_args()

    if not args.folder.is_dir():
        print(f"Error: '{args.folder}' is not a directory", file=sys.stderr)
        sys.exit(1)
    task_file = args.folder / "task.md"
    if not task_file.is_file():
        print(f"Error: '{task_file}' not found", file=sys.stderr)
        sys.exit(1)

    # Soft, prompt-level read confinement to keep the agent out of other runs'
    # files (the deny rules below block the Read/Grep tools on sensitive paths
    # but not bash reads; this instruction discourages those too).
    access_note = (
        "ACCESS: Stay within your current working directory. Only read and write "
        "files inside it; do not read or access files elsewhere on the machine "
        "(e.g. other projects, home dir, or system config) unless the task "
        "explicitly requires it.\n\n"
    )
    prompt = access_note + "Read task.md and complete the task described in it."
    if args.python_only:
        prompt = (
            "CONSTRAINT: Every single tool call (i.e., every step you take) must invoke Python — "
            "e.g., `python <script>.py`, `python -c '...'`, or any other valid way of running Python code. "
            "You are NOT allowed to run bare shell commands, bash scripts, or any non-Python executable. "
            "If you need to do anything — read files, process data, call APIs — do it through Python. "
            "No exceptions.\n\n"
            + prompt
        )

    TRACES_DIR.mkdir(exist_ok=True)
    out_file = TRACES_DIR / f"{args.name}.jsonl"

    session_id = str(uuid.uuid4())
    start_time = datetime.now(tz=timezone.utc)

    records: list = []
    resource_info: dict = {}
    port = find_free_port()
    server = HTTPServer(("localhost", port), make_handler(records, resource_info))
    threading.Thread(target=server.serve_forever, daemon=True).start()

    env = {
        **os.environ,
        # Telemetry master switches
        "CLAUDE_CODE_ENABLE_TELEMETRY": "1",
        "CLAUDE_CODE_ENHANCED_TELEMETRY_BETA": "1",
        # Traces -> local receiver
        "OTEL_TRACES_EXPORTER": "otlp",
        "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "http/json",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": f"http://localhost:{port}/v1/traces",
        "OTEL_TRACES_EXPORT_INTERVAL": "2000",
        # Logs -> local receiver (needed for api_request_body / api_response_body)
        "OTEL_LOGS_EXPORTER": "otlp",
        "OTEL_EXPORTER_OTLP_LOGS_PROTOCOL": "http/json",
        "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT": f"http://localhost:{port}/v1/logs",
        "OTEL_LOGS_EXPORT_INTERVAL": "2000",
        # Content flags
        "OTEL_LOG_USER_PROMPTS": "1",       # unredact prompt text in interaction span
        "OTEL_LOG_TOOL_DETAILS": "1",       # bash commands, file paths, tool params in spans
        "OTEL_LOG_TOOL_CONTENT": "1",       # tool input+output bodies in span events
        "OTEL_LOG_RAW_API_BODIES": "1",     # full LLM messages as log events (truncated at 60KB)
    }

    # --settings overrides project settings.json, ensuring our endpoints take precedence
    settings_dict = {"env": {
        "CLAUDE_CODE_ENABLE_TELEMETRY": "1",
        "CLAUDE_CODE_ENHANCED_TELEMETRY_BETA": "1",
        "OTEL_TRACES_EXPORTER": "otlp",
        "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "http/json",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": f"http://localhost:{port}/v1/traces",
        "OTEL_TRACES_EXPORT_INTERVAL": "2000",
        "OTEL_LOGS_EXPORTER": "otlp",
        "OTEL_EXPORTER_OTLP_LOGS_PROTOCOL": "http/json",
        "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT": f"http://localhost:{port}/v1/logs",
        "OTEL_LOGS_EXPORT_INTERVAL": "2000",
        "OTEL_LOG_USER_PROMPTS": "1",
        "OTEL_LOG_TOOL_DETAILS": "1",
        "OTEL_LOG_TOOL_CONTENT": "1",
        "OTEL_LOG_RAW_API_BODIES": "1",
    }}
    # Absolute-path glob for the project folder.
    # Docs: single '/' = project-relative, '//' = absolute filesystem root.
    # folder_abs already starts with '/', so prepending '/' gives the required '//' prefix.
    abs_glob = f"/{args.folder.resolve()}/**"

    # Permission-gated tools that need explicit allow entries in default mode.
    # Read/Glob/Grep/TodoWrite/Task tools are always available and need no allow entry.
    # WebFetch/WebSearch are intentionally omitted — they stay blocked.
    bash_pattern = "Bash(python*)" if args.python_only else "Bash(*)"
    monitor_pattern = "Monitor(python*)" if args.python_only else "Monitor(*)"
    allow_rules = [
        f"Write({abs_glob})",
        f"Edit({abs_glob})",
        f"NotebookEdit({abs_glob})",
        bash_pattern,
        monitor_pattern,
        "Skill(*)",
        "ExitPlanMode",
    ]
    # Deny reads of sensitive paths (deny overrides the always-available Read tool).
    # dontAsk mode auto-denies permission-gated tools not in allow — no explicit deny needed
    # for those. Deny rules are only needed for always-available tools that bypass the whitelist.
    deny_rules = [
        "Read(~/.claude/projects/**)",
        "Read(~/ParallelAgents/**)",
        "Glob(~/.claude/projects/**)",
        "Glob(~/ParallelAgents/**)",
        "Grep(~/.claude/projects/**)",
        "Grep(~/ParallelAgents/**)",
        "AskUserQuestion",
    ]
    settings_dict["permissions"] = {"allow": allow_rules, "deny": deny_rules}
    settings_override = json.dumps(settings_dict)

    print(f"[{args.name}] starting model={args.model} (trace -> {out_file})")
    result = subprocess.run(
        ["claude", "-p", prompt, "--permission-mode", "dontAsk", "--model", args.model,
         "--no-session-persistence", "--session-id", session_id, "--settings", settings_override,
         "--mcp-config", '{"mcpServers":{}}', "--strict-mcp-config"],
        cwd=args.folder,
        env=env,
    )

    print(f"[{args.name}] run complete, waiting {FLUSH_WAIT_SECS}s for span flush...")
    time.sleep(FLUSH_WAIT_SECS)
    server.shutdown()

    end_time = datetime.now(tz=timezone.utc)

    metadata = {
        "recordType": "metadata",
        "run_name": args.name,
        "session_id": session_id,
        "model": args.model,
        "folder": str(args.folder.resolve()),
        "prompt": prompt,
        "start_time": start_time.isoformat(),
        "end_time": end_time.isoformat(),
        "duration_s": round((end_time - start_time).total_seconds(), 2),
        "exit_code": result.returncode,
        "python_only": args.python_only,
        **resource_info,
    }

    def sort_key(r):
        return r.get("startTime") or r.get("time") or ""

    with open(out_file, "w") as f:
        f.write(json.dumps(metadata) + "\n")
        for record in sorted(records, key=sort_key):
            f.write(json.dumps(record) + "\n")

    span_count = sum(1 for r in records if r["recordType"] == "span")
    log_count = sum(1 for r in records if r["recordType"] == "log")
    print(f"[{args.name}] saved {span_count} spans + {log_count} log events -> {out_file}")
    sys.exit(result.returncode)


if __name__ == "__main__":
    main()
