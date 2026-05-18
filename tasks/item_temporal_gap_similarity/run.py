#!/usr/bin/env python3
"""
Create a project folder for item_temporal_gap_similarity and run Claude Code on it.

Task: find the unordered item pair {X*, Y*} that maximises temporal-gap similarity,
defined as the mean of four factors (coverage, proximity, occasion_rate,
channel_consistency), each in [0, 1].

Usage:
    python run.py --mode <vanilla|duckloop> --sf <sf> --model <model> --run_id <id>
                  [--interactive]

Project folder (under ~/paragent_projects/):
    item_temporal_gap_similarity_{mode}_sf{sf}_{model}_{yymmdd}_{hhmmss}/

Contents of the project folder:
    db.duckdb          — copy of tpcds/databases/base_sf{sf}.duckdb
    task.md            — task description (vanilla or duckloop variant)
    similarity.sql     — parameterised SQL template for sim(X, Y)

Modes:
    --interactive   Set up the project folder and print the claude launch command
                    and initial prompt; do not run Claude automatically.
                    --run_id is not required in this mode.
    (default)       Run Claude non-interactively via `claude -p`; --run_id required.

Results saved to (non-interactive mode only):
    <repo>/results/item_temporal_gap_similarity/{mode}_sf{sf}/{model}/run_{run_id}/
        best_pair.csv   — single-row output of similarity.sql on (X*, Y*)
        raw_trace.jsonl — OTLP spans and logs from the Claude Code session
"""
import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

TASK_NAME    = "item_temporal_gap_similarity"
TASK_DIR     = Path(__file__).parent                   # tasks/item_temporal_gap_similarity/
REPO_ROOT    = TASK_DIR.parent.parent                  # ParallelAgents/
PROJECTS_DIR = Path.home() / "paragent_projects"
RESULTS_DIR  = REPO_ROOT / "results" / TASK_NAME
FLUSH_WAIT_SECS = 7

RESOURCE_FIELDS = frozenset({
    "host.arch", "os.type", "os.version", "service.name", "service.version",
    "wsl.version", "terminal.type", "session.id",
})
UNSAFE_FIELDS = frozenset({
    "organization.id", "user.email", "user.account_uuid", "user.account_id",
})

PROMPT = "Complete the task described in task.md."


# ── OTLP helpers ──────────────────────────────────────────────────────────────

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
                            end_ns   = span.get("endTimeUnixNano",   "0")
                            span_attrs = {
                                k: v for k, v in parse_attrs(span.get("attributes", [])).items()
                                if k not in RESOURCE_FIELDS and k not in UNSAFE_FIELDS
                            }
                            events = [
                                {
                                    "name": e.get("name"),
                                    "time": ns_to_iso(e.get("timeUnixNano", "0")),
                                    **parse_attrs(e.get("attributes", [])),
                                }
                                for e in span.get("events", [])
                            ]
                            record = {
                                "recordType":  "span",
                                "name":        span.get("name"),
                                "traceId":     span.get("traceId"),
                                "spanId":      span.get("spanId"),
                                "parentSpanId":span.get("parentSpanId", ""),
                                "startTime":   ns_to_iso(start_ns),
                                "endTime":     ns_to_iso(end_ns),
                                "durationMs":  round((int(end_ns) - int(start_ns)) / 1e6, 2),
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


# ── telemetry env ──────────────────────────────────────────────────────────────

def make_telemetry_env(port: int) -> dict:
    return {
        "CLAUDE_CODE_ENABLE_TELEMETRY":          "1",
        "CLAUDE_CODE_ENHANCED_TELEMETRY_BETA":   "1",
        "OTEL_TRACES_EXPORTER":                  "otlp",
        "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL":    "http/json",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT":    f"http://localhost:{port}/v1/traces",
        "OTEL_TRACES_EXPORT_INTERVAL":           "2000",
        "OTEL_LOGS_EXPORTER":                    "otlp",
        "OTEL_EXPORTER_OTLP_LOGS_PROTOCOL":      "http/json",
        "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT":      f"http://localhost:{port}/v1/logs",
        "OTEL_LOGS_EXPORT_INTERVAL":             "2000",
        "OTEL_LOG_USER_PROMPTS":                 "1",
        "OTEL_LOG_TOOL_DETAILS":                 "1",
        "OTEL_LOG_TOOL_CONTENT":                 "1",
        "OTEL_LOG_RAW_API_BODIES":               "1",
    }


# ── project setup ──────────────────────────────────────────────────────────────

def setup_project_dir(mode: str, sf: str, model: str, timestamp: str) -> Path:
    folder_name = f"{TASK_NAME}_{mode}_sf{sf}_{model}_{timestamp}"
    project_dir = PROJECTS_DIR / folder_name
    project_dir.mkdir(parents=True, exist_ok=False)

    # Database
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not db_src.exists():
        raise FileNotFoundError(f"Database not found: {db_src}")
    shutil.copy2(db_src, project_dir / "db.duckdb")

    # Task description — renamed to task.md inside the project
    task_src = TASK_DIR / ("task_vanilla.md" if mode == "vanilla" else "task.md")
    if not task_src.exists():
        raise FileNotFoundError(f"Task file not found: {task_src}")
    shutil.copy2(task_src, project_dir / "task.md")

    # SQL template
    shutil.copy2(TASK_DIR / "similarity.sql", project_dir / "similarity.sql")

    print(f"[setup] {project_dir}")
    return project_dir


# ── Claude Code settings ───────────────────────────────────────────────────────

def build_settings(project_dir: Path, port: int | None = None) -> str:
    """Return a JSON settings string.  If port is given, telemetry env vars are included."""
    abs_glob = str(project_dir.resolve()) + "/**"

    ban_folder_list = [Path.home() / "paragent_projects/projects", Path.home() / "paragent_projects/.history"]
    for p in Path.home().iterdir():
        if p.is_dir() and p.name != "paragent_projects":
            ban_folder_list.append(f"/{str(p.resolve())}/**")

    deny_list = ["AskUserQuestion"]
    for op in ("Read", "Glob", "Grep"):
        deny_list += [f"{op}({folder})" for folder in ban_folder_list]

    settings: dict = {
        "permissions": {
            "allow": [
                f"Write({abs_glob})",
                f"Edit({abs_glob})",
                f"NotebookEdit({abs_glob})",
                "Bash(*)",
                "Monitor(*)",
                "Skill(*)",
                "ExitPlanMode",
            ],
            "deny": deny_list,
        },
    }
    if port is not None:
        settings["env"] = make_telemetry_env(port)

    return json.dumps(settings)


# ── archive ────────────────────────────────────────────────────────────────────

def archive_project_dir(project_dir: Path):
    archive_dir = PROJECTS_DIR / "archive"
    archive_dir.mkdir(parents=True, exist_ok=True)
    dst = archive_dir / project_dir.name
    shutil.move(str(project_dir), str(dst))
    print(f"[archive] {project_dir.name} -> {dst}")


# ── main ───────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", required=True, choices=["vanilla", "duckloop"],
                        help="vanilla = task_vanilla.md; duckloop = task.md")
    parser.add_argument("--sf", required=True,
                        help="TPC-DS scale factor (e.g. 1, 10)")
    parser.add_argument("--model", default="sonnet",
                        help="Claude model slug (e.g. sonnet, opus, haiku)")
    parser.add_argument("--run_id", default=None,
                        help="Run ID used in the output path (required in non-interactive mode)")
    parser.add_argument("--interactive", action="store_true",
                        help="Set up the project and print the launch command instead of running Claude")
    args = parser.parse_args()

    timestamp   = datetime.now().strftime("%y%m%d_%H%M%S")
    project_dir = setup_project_dir(args.mode, args.sf, args.model, timestamp)

    if args.interactive:
        settings_path = project_dir / ".claude" / "settings.json"
        settings_path.parent.mkdir(exist_ok=True)
        # settings_path.write_text(build_settings(project_dir))  # no port → no telemetry
        with open(settings_path, 'w') as file:
            json.dump(json.loads(build_settings(project_dir)), file, indent=2)
        cmd = (
            f"cd {project_dir} && "
            f"claude --model {args.model} --permission-mode dontAsk"
        )
        print(f"\n[interactive] project ready: {project_dir}")
        print(f"\n[interactive] launch command:\n  {cmd}")
        print(f"\n[interactive] initial prompt:\n  {PROMPT}")
        return

    if args.run_id is None:
        print("[error] --run_id is required in non-interactive mode")
        sys.exit(1)

    port = find_free_port()
    records: list       = []
    resource_info: dict = {}
    server = HTTPServer(("localhost", port), make_handler(records, resource_info))
    threading.Thread(target=server.serve_forever, daemon=True).start()

    api_key = os.environ.get("ANTHROPIC_API_KEY", "")
    if not api_key:
        print("[warn] ANTHROPIC_API_KEY not set — will use Claude Code account credits")

    env = {
        **os.environ,
        **make_telemetry_env(port),
        **({"ANTHROPIC_API_KEY": api_key} if api_key else {}),
    }
    settings   = build_settings(project_dir, port)
    session_id = str(uuid.uuid4())
    start_time = datetime.now(tz=timezone.utc)

    print(
        f"[run] task={TASK_NAME} mode={args.mode} sf={args.sf} "
        f"model={args.model} run_id={args.run_id} (OTLP port={port})"
    )
    proc = subprocess.Popen(
        [
            "claude", "-p", PROMPT,
            "--permission-mode", "dontAsk",
            "--model", args.model,
            "--no-session-persistence",
            "--session-id", session_id,
            "--settings", settings,
        ],
        cwd=project_dir,
        env=env,
    )
    proc.wait()

    exit_code = proc.returncode
    end_time  = datetime.now(tz=timezone.utc)
    print(f"[run] complete (exit {exit_code}), waiting {FLUSH_WAIT_SECS}s for flush...")
    time.sleep(FLUSH_WAIT_SECS)
    server.shutdown()

    # ── save results ───────────────────────────────────────────────────────────
    trace_dst_dir = (
        RESULTS_DIR
        / f"{args.mode}_sf{args.sf}"
        / args.model
        / f"run_{args.run_id}"
    )
    trace_dst_dir.mkdir(parents=True, exist_ok=True)

    csv_src = project_dir / "best_pair.csv"
    if csv_src.exists():
        shutil.copy2(csv_src, trace_dst_dir / "best_pair.csv")
        print(f"[result] -> {trace_dst_dir / 'best_pair.csv'}")
    else:
        print(f"[result] WARNING: no best_pair.csv found in {project_dir}")

    metadata = {
        "recordType": "metadata",
        "run_id":     args.run_id,
        "session_id": session_id,
        "task":       TASK_NAME,
        "mode":       args.mode,
        "sf":         args.sf,
        "model":      args.model,
        "folder":     str(project_dir.resolve()),
        "prompt":     PROMPT,
        "start_time": start_time.isoformat(),
        "end_time":   end_time.isoformat(),
        "duration_s": round((end_time - start_time).total_seconds(), 2),
        "exit_code":  exit_code,
        **resource_info,
    }

    def sort_key(r):
        return r.get("startTime") or r.get("time") or ""

    trace_dst = trace_dst_dir / "raw_trace.jsonl"
    with open(trace_dst, "w") as f:
        f.write(json.dumps(metadata) + "\n")
        for record in sorted(records, key=sort_key):
            f.write(json.dumps(record) + "\n")

    span_count = sum(1 for r in records if r["recordType"] == "span")
    log_count  = sum(1 for r in records if r["recordType"] == "log")
    print(f"[trace] {span_count} spans + {log_count} logs -> {trace_dst}")

    archive_project_dir(project_dir)
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
