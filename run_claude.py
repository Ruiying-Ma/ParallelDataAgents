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
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

REPO_ROOT = Path(__file__).parent
TRACES_DIR = REPO_ROOT / "traces"
PARSE_TRACE = REPO_ROOT / "parse_trace.py"
TASKS_DIR = REPO_ROOT / "tasks"
FLUSH_WAIT_SECS = 7
# Hard wall-clock cap on a single agent run. On the deadline the whole agent
# process group is SIGKILLed and the partial trial is archived as usual.
HARD_TIMEOUT_S = 10000

# Unified prompt sent to every agent. Defined once here and imported by
# run_codex.py and tasks/runner.py so all three stay byte-identical and trials
# remain comparable. No python-only constraint (dropped); the access note and
# the 24GB DuckDB memory note are always included.
AGENT_PROMPT = (
    "Complete the task described below.\n\n"
    "Stay within your current working directory. Only read and write files "
    "inside it; do not read or access files elsewhere on the machine (e.g. "
    "other projects, home dir, or system config) unless the task explicitly "
    "requires it.\n\n"
    "Keep the total memory used by everything you run under 24GB — leaving at "
    "least 8GB of the machine's 32GB RAM free — so it never crashes. Treat this "
    "as a hard limit to stay beneath, not something to optimize: set DuckDB's "
    "memory_limit in your DuckDB calls, avoid loading large results or tables "
    "into memory at once, and account for concurrent connections, subprocesses, "
    "intermediate files, Python objects, and so on."
)


def build_agent_prompt(folder, *, remove: bool = True) -> str:
    """Assemble the full user prompt sent to the agent.

    The task description (``task.md``) and, for duckloop layouts, the interface
    doc (``loop_augmented_duckdb.md``) are inlined INTO the prompt rather than
    left as files the agent reads. Layout: the shared ``AGENT_PROMPT`` header,
    then ``---``, then the task.md content (which for duckloop already ends with
    ``---`` + the connector line pointing "below"), then the README content.

    ``task.md`` is at the folder root, or under ``work/`` for a prepared wrap
    layout (agent cwd = ``work/``); ``loop_augmented_duckdb.md`` (if any) sits
    alongside it. When ``remove`` is True (the real run) both files are deleted
    after reading, so they no longer exist in the agent's working directory —
    their content lives only in this prompt, which is recorded in the trace.
    Pass ``remove=False`` to preview the prompt without disturbing the folder.
    """
    from pathlib import Path
    folder = Path(folder)
    task_md = next(
        (base / "task.md" for base in (folder, folder / "work")
         if (base / "task.md").is_file()),
        None,
    )
    if task_md is None:
        raise FileNotFoundError(f"task.md not found under {folder} or {folder}/work")
    parts = [AGENT_PROMPT, "---", task_md.read_text().strip()]
    readme = task_md.parent / "loop_augmented_duckdb.md"
    if readme.is_file():
        parts.append(readme.read_text().strip())
    prompt = "\n\n".join(parts)
    if remove:
        task_md.unlink()
        if readme.is_file():
            readme.unlink()
    return prompt

# Fields that belong only in metadata (OTLP resource-level, same for every record)
RESOURCE_FIELDS = frozenset({
    "host.arch", "os.type", "os.version", "service.name", "service.version",
    "wsl.version", "terminal.type", "session.id",
})

# Fields that must never be logged anywhere (privacy / security)
UNSAFE_FIELDS = frozenset({
    "organization.id", "user.email", "user.account_uuid", "user.account_id",
})


# ── duckloop variant wiring (opt-in, --duckloop) ────────────────────────────────
# The setup detail lives in tasks/runner.py (next to build_duckloop_package);
# run_claude.py and run_codex.py just reuse it so all three prepare the project
# folder identically. ``tasks/`` is not a package, so import ``runner`` directly.
sys.path.insert(0, str(REPO_ROOT / "tasks"))
from runner import (  # noqa: E402
    add_duckloop_args,
    duckloop_agent_env,
    duckloop_paths,
    fold_wrap_loop_events,
    setup_duckloop_variant,
)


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


def find_cc_native_trace(project_dir: Path) -> Path | None:
    """Locate the Claude Code native conversation transcript for this run.

    Claude Code stores transcripts under ~/.claude/projects/<encoded>/, where
    <encoded> is the project's absolute path with both '/' and '_' replaced by
    '-'. We reconstruct that dir and take its most-recent .jsonl. NOTE: the
    transcript only exists if the run did NOT pass --no-session-persistence.
    """
    encoded = str(project_dir.resolve()).replace("/", "-").replace("_", "-")
    cc_dir = Path.home() / ".claude" / "projects" / encoded
    if not cc_dir.is_dir():
        return None
    jsonl_files = sorted(cc_dir.glob("*.jsonl"), key=lambda p: p.stat().st_mtime, reverse=True)
    return jsonl_files[0] if jsonl_files else None


def final_answer_from_trace(trace_path: Path) -> str:
    """Return the text of the last assistant message in a CC native trace.

    In `claude -p` mode this is the agent's final answer (what it prints to
    stdout when the run ends).
    """
    last = ""
    for line in trace_path.read_text().splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            r = json.loads(line)
        except json.JSONDecodeError:
            continue
        if r.get("type") != "assistant":
            continue
        content = r.get("message", {}).get("content", "")
        if isinstance(content, str):
            txt = content
        elif isinstance(content, list):
            txt = "\n".join(
                b.get("text", "") for b in content
                if isinstance(b, dict) and b.get("type") == "text"
            )
        else:
            txt = ""
        if txt.strip():
            last = txt
    return last


def resolve_trials_dir(project_dir: Path) -> Path | None:
    """Map a project dir to tasks/<task>/trials/<project_name>.

    The task name is the longest directory under tasks/ that the project
    folder name equals or is prefixed by (handles task names that are
    prefixes of others, e.g. habitual_returner_discovery vs ..._hard).
    """
    if not TASKS_DIR.is_dir():
        return None
    name = project_dir.name
    cands = [
        p.name for p in TASKS_DIR.iterdir()
        if p.is_dir() and (name == p.name or name.startswith(p.name + "_"))
    ]
    if not cands:
        return None
    task = max(cands, key=len)
    return TASKS_DIR / task / "trials" / name


def archive_run(project_dir: Path, session_id: str, run_name: str,
                cc_cwd: Path | None = None) -> None:
    """Post-run pipeline: assemble trial artifacts, then file the project away.

    1. Copy the CC native conversation trace -> <project>/raw_trace.jsonl.
    2. Run parse_trace.py on it -> <project>/time.txt, then append the run's
       final answer (last assistant message) to time.txt.
    3. Delete db.duckdb from the project dir.
    4. Copy the project dir under tasks/<task>/trials/.
    5. Move the project dir under <paragent_projects>/projects/.

    ``project_dir`` is where artifacts are written / archived from (the parent
    for the wrap variant). ``cc_cwd`` is the directory the agent actually ran in
    (its cwd) — CC names its transcript dir after that path, so the lookup uses
    it; defaults to ``project_dir`` when the agent ran in the project dir itself.
    """
    project_dir = project_dir.resolve()

    # Fold the wrap layout's sandbox-written loop log (work/.loop_events.jsonl)
    # into <project_dir>/duckloop_events.jsonl before archiving. No-op otherwise.
    fold_wrap_loop_events(project_dir)

    # 1. CC native trace -> raw_trace.jsonl
    raw_trace = project_dir / "raw_trace.jsonl"
    cc_trace = find_cc_native_trace((cc_cwd or project_dir).resolve())
    if cc_trace is not None:
        shutil.copy2(cc_trace, raw_trace)
        print(f"[{run_name}] CC native trace -> {raw_trace}")
    else:
        print(f"[{run_name}] WARNING: no CC native conversation trace found for "
              f"session {session_id} (was --no-session-persistence passed?); "
              f"skipping raw_trace.jsonl / time.txt")

    # 2. parse_trace.py -> time.txt (+ appended final answer)
    if raw_trace.is_file():
        time_txt = project_dir / "time.txt"
        proc = subprocess.run(
            [sys.executable, str(PARSE_TRACE), str(raw_trace),
             "-o", str(project_dir / "raw_trace.html")],
            capture_output=True, text=True,
        )
        final_answer = final_answer_from_trace(raw_trace)
        # Keep the latency breakdown; drop parse_trace.py's "Written → <html>"
        # side-effect notice so time.txt holds only the breakdown + final answer.
        latency = "".join(
            line + "\n" for line in proc.stdout.splitlines()
            if not line.startswith("Written → ")
        )
        with open(time_txt, "w") as tf:
            tf.write(f"$ python {PARSE_TRACE} {raw_trace}\n")
            tf.write(latency)
            if proc.stderr.strip():
                tf.write(proc.stderr)
            tf.write("\n" + final_answer.rstrip() + "\n")
        print(f"[{run_name}] latency + final answer -> {time_txt}")

    # 3. drop the database (don't ship the large db with the trial). The wrap
    #    variant keeps the full db in work/; other variants at the root.
    for db in (project_dir / "db.duckdb", project_dir / "work" / "db.duckdb"):
        if db.exists():
            db.unlink()
            print(f"[{run_name}] removed {db}")

    # 4. copy the project dir into the task's trials/
    trials_dst = resolve_trials_dir(project_dir)
    if trials_dst is not None:
        trials_dst.parent.mkdir(parents=True, exist_ok=True)
        if trials_dst.exists():
            shutil.rmtree(trials_dst)
        shutil.copytree(project_dir, trials_dst)
        print(f"[{run_name}] copied -> {trials_dst}")
    else:
        print(f"[{run_name}] WARNING: no matching task under {TASKS_DIR} for "
              f"'{project_dir.name}'; skipping trials/ copy")

    # 5. move the project dir under <parent>/projects/
    projects_dir = project_dir.parent / "projects"
    projects_dir.mkdir(parents=True, exist_ok=True)
    moved = projects_dir / project_dir.name
    if project_dir.parent.name == "projects":
        print(f"[{run_name}] already under projects/; not moving")
    else:
        if moved.exists():
            shutil.rmtree(moved)
        shutil.move(str(project_dir), str(moved))
        print(f"[{run_name}] moved -> {moved}")


def _tool_input_summary(name: str, inp: dict) -> str:
    """One-line preview of a tool call's input, à la interactive mode."""
    if not isinstance(inp, dict):
        return ""
    if name == "Bash":
        return inp.get("command", "")
    if name in ("Read", "Write", "Edit", "NotebookEdit"):
        return inp.get("file_path", "")
    if name in ("Grep", "Glob"):
        return inp.get("pattern", "")
    if name == "Task" or name == "Agent":
        return (inp.get("description") or inp.get("prompt", ""))
    # generic: compact key=val of small scalar fields
    bits = [f"{k}={v}" for k, v in inp.items() if isinstance(v, (str, int, float, bool))]
    return ", ".join(bits)


def _clip(text: str, limit: int = 800) -> str:
    text = str(text)
    return text if len(text) <= limit else text[:limit] + f"… (+{len(text) - limit} chars)"


def render_stream_event(ev: dict) -> None:
    """Print one stream-json event the way interactive mode shows it."""
    et = ev.get("type")

    if et == "system" and ev.get("subtype") == "init":
        tools = ev.get("tools", [])
        print(f"● init  model={ev.get('model', '?')}  cwd={ev.get('cwd', '?')}  "
              f"tools={len(tools)}")
        return

    if et == "assistant":
        for b in ev.get("message", {}).get("content", []):
            if not isinstance(b, dict):
                continue
            bt = b.get("type")
            if bt == "thinking":
                think = b.get("thinking", "").strip()
                if think:
                    print(f"\n[thinking] {_clip(think)}")
            elif bt == "text":
                txt = b.get("text", "").strip()
                if txt:
                    print(f"\n{txt}")
            elif bt == "tool_use":
                summary = _tool_input_summary(b.get("name", "?"), b.get("input", {}))
                print(f"\n● {b.get('name', '?')}({_clip(summary, 200)})")
        return

    if et == "user":
        for b in ev.get("message", {}).get("content", []):
            if isinstance(b, dict) and b.get("type") == "tool_result":
                content = b.get("content", "")
                if isinstance(content, list):
                    content = "\n".join(
                        c.get("text", "") for c in content
                        if isinstance(c, dict) and c.get("type") == "text"
                    )
                tag = "error" if b.get("is_error") else "result"
                print(f"  ⎿ [{tag}] {_clip(content, 800)}")
        return

    if et == "result":
        dur = ev.get("duration_ms")
        cost = ev.get("total_cost_usd")
        extra = []
        if dur is not None:
            extra.append(f"duration={round(dur / 1000, 1)}s")
        if cost is not None:
            extra.append(f"cost=${cost:.4f}")
        if ev.get("is_error"):
            extra.append("ERROR")
        print(f"\n● done  {'  '.join(extra)}")


def run_and_render(cmd: list, cwd: Path, env: dict, timeout_s: int = HARD_TIMEOUT_S) -> int:
    """Run `claude` with stream-json output, rendering each event live.

    Returns the process exit code. stderr is left attached to the terminal so
    real errors still surface; stdout is the JSON event stream we parse.

    A hard wall-clock timeout (``timeout_s``, disabled if <= 0) bounds the run.
    The child is started in its own session (so it is a process-group leader):
    on the deadline a watchdog SIGKILLs the entire group — `claude` plus every
    bash/tool subprocess it spawned — not just the top process. That closes
    stdout, the render loop hits EOF, ``proc.wait()`` returns (-SIGKILL), and
    main() goes on to archive the partial trial exactly as on a clean exit.
    """
    # start_new_session=True detaches the child into its own process group,
    # keyed by proc.pid, so os.killpg below cannot touch this (the parent) or
    # its caller (runner.py) — only the agent and its descendants.
    proc = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=subprocess.PIPE,
                            text=True, start_new_session=True)

    def _kill_group():
        print(f"\n[{'hard-timeout'}] {timeout_s}s wall-clock cap reached; "
              f"SIGKILLing agent process group (pid {proc.pid})", file=sys.stderr)
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass

    watchdog = threading.Timer(timeout_s, _kill_group) if timeout_s > 0 else None
    if watchdog is not None:
        watchdog.daemon = True
        watchdog.start()
    try:
        for line in proc.stdout:
            line = line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                # Not a JSON event (shouldn't normally happen) — echo raw.
                print(line)
                continue
            render_stream_event(ev)
        return proc.wait()
    finally:
        if watchdog is not None:
            watchdog.cancel()


def main():
    parser = argparse.ArgumentParser(description="Run Claude Code and capture full trace.")
    parser.add_argument("folder", type=Path, help="Project directory to run Claude Code in (must contain task.md)")
    parser.add_argument("--name", required=True, help="Run name (used as trace filename)")
    parser.add_argument("--model", default="sonnet", help="Model to use (e.g. sonnet, opus, haiku, claude-sonnet-4-6)")
    parser.add_argument("--python-only", action="store_true", help="Deprecated/inert: accepted for backward compatibility but no longer changes the prompt")
    parser.add_argument("--bash-default-timeout-ms", type=int, default=None,
                        help="BASH_DEFAULT_TIMEOUT_MS injected into the run's settings env: "
                             "default per-command Bash timeout / fg->bg push threshold in ms "
                             "(Claude Code default 120000). Omit to leave unset.")
    parser.add_argument("--bash-max-timeout-ms", type=int, default=None,
                        help="BASH_MAX_TIMEOUT_MS injected into the run's settings env: "
                             "ceiling on a model-requested per-command Bash timeout in ms "
                             "(Claude Code default 600000). Omit to leave unset.")
    parser.add_argument("--hard-timeout-s", type=int, default=HARD_TIMEOUT_S,
                        help="Hard wall-clock cap for the whole agent run in seconds "
                             f"(default {HARD_TIMEOUT_S}). On the deadline the agent "
                             "process group is SIGKILLed and the partial trial archived. "
                             "Set <= 0 to disable.")
    add_duckloop_args(parser)
    args = parser.parse_args()

    if not args.folder.is_dir():
        print(f"Error: '{args.folder}' is not a directory", file=sys.stderr)
        sys.exit(1)
    # task.md is at the folder root normally, or under work/ for an
    # already-prepared wrap layout (agent cwd = work/). Accept either.
    if not (args.folder / "task.md").is_file() and not (args.folder / "work" / "task.md").is_file():
        print(f"Error: '{args.folder / 'task.md'}' (or work/task.md) not found", file=sys.stderr)
        sys.exit(1)

    # Opt-in: set up a duckloop variant in the project dir before the run
    # (assemble duckloop/, build the sample DB, append the README to task.md).
    if args.duckloop:
        setup_duckloop_variant(
            args.folder, args.duckloop,
            sample_ratio=args.sample_ratio,
            min_rows=args.sample_min_rows,
            max_rows=args.sample_max_rows,
        )

    # Unified prompt, identical across run_claude.py / run_codex.py / runner.py
    # (see AGENT_PROMPT + build_agent_prompt). The task.md (and, for duckloop, the
    # loop_augmented_duckdb.md interface doc) are inlined into the prompt and then
    # REMOVED from the agent's working directory. --python-only is accepted for
    # backward compatibility but no longer alters the prompt.
    prompt = build_agent_prompt(args.folder)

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
    # Per-command Bash timeout knobs. `--settings` overrides the project's
    # settings.json, so these MUST be injected into settings_dict["env"] to take
    # effect (also mirror them into the process env). BASH_DEFAULT_TIMEOUT_MS is
    # the deadline used when the model requests no timeout (and the fg->bg push
    # threshold); BASH_MAX_TIMEOUT_MS caps a model-requested timeout. Omit to
    # leave Claude Code at its defaults (120000 / 600000).
    if args.bash_default_timeout_ms is not None:
        settings_dict["env"]["BASH_DEFAULT_TIMEOUT_MS"] = str(args.bash_default_timeout_ms)
        env["BASH_DEFAULT_TIMEOUT_MS"] = str(args.bash_default_timeout_ms)
    if args.bash_max_timeout_ms is not None:
        settings_dict["env"]["BASH_MAX_TIMEOUT_MS"] = str(args.bash_max_timeout_ms)
        env["BASH_MAX_TIMEOUT_MS"] = str(args.bash_max_timeout_ms)
    # Transparent-wrapper duckloop variant: put the project dir on PYTHONPATH so
    # its sitecustomize.py runs at interpreter startup and rebinds `import
    # duckdb` to the sample-backed wrapper. Mirror into both the process env
    # (inherited by bash-tool subprocesses) and settings env. Prepend to any
    # existing PYTHONPATH rather than clobbering it. No-op for other variants.
    _dl_env = duckloop_agent_env(args.folder, args.duckloop)
    if _dl_env.get("PYTHONPATH") and os.environ.get("PYTHONPATH"):
        _dl_env["PYTHONPATH"] = _dl_env["PYTHONPATH"] + os.pathsep + os.environ["PYTHONPATH"]
    env.update(_dl_env)
    settings_dict["env"].update(_dl_env)
    # Agent cwd: for the wrap variant this is <folder>/work (the sample, the
    # duckloop package and all artifacts stay in <folder>, outside it); for other
    # variants it is <folder>. Writes are allowed under the agent's cwd only.
    agent_cwd, _artifact_dir = duckloop_paths(args.folder, args.duckloop)
    # Absolute-path glob for the agent's working dir.
    # Docs: single '/' = project-relative, '//' = absolute filesystem root.
    # folder_abs already starts with '/', so prepending '/' gives the required '//' prefix.
    abs_glob = f"/{agent_cwd}/**"

    # Permission-gated tools that need explicit allow entries in default mode.
    # Read/Glob/Grep/TodoWrite/Task tools are always available and need no allow entry.
    # WebFetch/WebSearch are intentionally omitted — they stay blocked.
    #
    # NB: even under --python-only we allow Bash(*)/Monitor(*), NOT Bash(python*).
    # In --permission-mode dontAsk, Claude Code must prove a command matches an
    # allow rule before running it; for a multi-line `python -c "..."` whose
    # inline script contains shell-significant tokens (triple-quotes, open('...'),
    # subprocess, redirections, $(...), ...) the matcher cannot confirm the whole
    # command is "only python" and auto-denies it. That spuriously blocked legit
    # python steps. python-only is therefore enforced by the PROMPT constraint
    # alone (added above) — a soft guarantee, same as the original runner.
    allow_rules = [
        f"Write({abs_glob})",
        f"Edit({abs_glob})",
        f"NotebookEdit({abs_glob})",
        "Bash(*)",
        "Monitor(*)",
        "Skill(*)",
        "ExitPlanMode",
    ]
    # Deny rules — ported verbatim from the original committed runner.py
    # _build_settings so new runs match earlier trials' confinement:
    #   * Read/Glob/Grep blocked on every home dir EXCEPT paragent_projects,
    #     plus paragent_projects/projects and paragent_projects/.history
    #     (keeps the agent out of other runs' files, the repo, and home/system);
    #   * Write/Edit/NotebookEdit blocked on the project's read-only duckloop/;
    #   * AskUserQuestion blocked.
    # dontAsk already auto-denies permission-gated tools not in `allow`; these
    # entries exist for the always-available Read/Glob/Grep tools.
    duckloop_glob = f"/{args.folder.resolve()}/duckloop/**"
    ban_folder_list = [
        "/" + str(Path.home() / "paragent_projects/projects"),
        "/" + str(Path.home() / "paragent_projects/.history"),
    ]
    for p in Path.home().iterdir():
        if p.is_dir() and p.name != "paragent_projects":
            ban_folder_list.append(f"/{str(p.resolve())}/**")
    deny_rules = ["AskUserQuestion"]
    for op in ("Read", "Glob", "Grep"):
        deny_rules += [f"{op}({folder})" for folder in ban_folder_list]
    for op in ("Write", "Edit", "NotebookEdit"):
        deny_rules.append(f"{op}({duckloop_glob})")
    # Transparent-wrapper variant: the agent must reach the database only
    # through the (sample-backed) Python wrapper, so block the raw duckdb CLI.
    if args.duckloop in ("wrap", "wrap_pool"):
        deny_rules.append("Bash(duckdb:*)")
    settings_dict["permissions"] = {"allow": allow_rules, "deny": deny_rules}
    settings_override = json.dumps(settings_dict)

    print(f"[{args.name}] starting model={args.model} (trace -> {out_file})")
    # NB: we intentionally do NOT pass --no-session-persistence. That flag stops
    # Claude Code from writing the conversation transcript to
    # ~/.claude/projects/<encoded>/<session_id>.jsonl, which is the CC native
    # trace we copy to the project dir as raw_trace.jsonl (and feed to
    # parse_trace.py). With persistence on, the transcript is named by our
    # --session-id, so archive_run() can find it deterministically.
    # stream-json + --verbose make `claude -p` emit one JSON event per line as
    # the run progresses (LLM messages, tool calls, tool results, final result),
    # which run_and_render() prints live — the same things you'd see in
    # interactive mode, but batchable. (No --include-partial-messages: we render
    # at message granularity, not token-by-token.)
    returncode = run_and_render(
        ["claude", "-p", prompt, "--permission-mode", "dontAsk", "--model", args.model,
         "--session-id", session_id, "--settings", settings_override,
         "--mcp-config", '{"mcpServers":{}}', "--strict-mcp-config",
         "--output-format", "stream-json", "--verbose"],
        cwd=agent_cwd,
        env=env,
        timeout_s=args.hard_timeout_s,
    )
    # A process-group SIGKILL from the hard-timeout watchdog surfaces as a
    # negative return code (-SIGKILL); flag it so the metadata records the cap.
    timed_out = returncode == -signal.SIGKILL
    if timed_out:
        print(f"[{args.name}] HARD TIMEOUT: run exceeded {args.hard_timeout_s}s "
              f"and was killed; archiving partial trial")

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
        "exit_code": returncode,
        "timed_out": timed_out,
        "hard_timeout_s": args.hard_timeout_s,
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

    # Post-run: assemble trial artifacts in the project dir, then file it away.
    # cc_cwd tells archive where CC stored the transcript (named after the agent's
    # cwd), which is work/ for the wrap variant.
    archive_run(args.folder, session_id, args.name, cc_cwd=agent_cwd)

    sys.exit(returncode)


if __name__ == "__main__":
    main()
