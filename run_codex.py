#!/usr/bin/env python3
"""
Run an OpenAI Codex agent non-interactively (via the openai-codex Python SDK) and
capture the full event trace + final result as a JSONL file.

Usage: python run_codex.py <folder> --name <run_name> [--model gpt-5.5] [--python-only]
Trace written to: ~/ParallelAgents/traces/<run_name>.jsonl

Events are rendered live as they stream (reasoning, commands, file changes,
agent messages), and after the run the project is archived exactly like
run_claude.py: the trace is copied in as raw_trace.jsonl, parse_trace.py
(codex-aware) writes time.txt + final answer, db.duckdb is removed, the project
is copied into tasks/<task>/trials/ and then moved under <parent>/projects/.

This mirrors run_claude.py:
  - Limited access:
      WRITES are confined to the working dir (the <folder> created by the runner)
      at the OS level by Codex's workspace-write sandbox + deny_all approvals (no
      escalation outside the sandbox) + an isolated CODEX_HOME. /tmp and $TMPDIR
      are excluded from the writable roots so writes land only in the workspace.
      READS are NOT OS-confined: Codex reads files via shell commands, and the
      workspace-write sandbox mounts the filesystem readable, so deny_read config
      does not stop shell reads. This matches run_claude.py's effective level
      (its Read/Grep deny rules likewise don't block `bash cat`). Reads outside
      the working dir are discouraged via a prompt-level instruction only.
      (For airtight read confinement, wrap this process in a bubblewrap that
      masks the sensitive dirs — intentionally not done here.)
  - Full local trace: every Codex notification (events) is logged locally.
  - Auth via API key from .env: uses the OpenAI key as a custom Codex model
    provider (no ChatGPT login, nothing leaves this machine except model calls).

Each line in the JSONL is one record with a "recordType" field:
  "metadata" — single header line: run config, timings, final response, usage
  "event"    — one Codex notification (method + flattened payload)

Requirements (install once):
  pip install openai-codex python-dotenv
(`openai-codex` pulls in the pinned Codex runtime binary.)
"""
import argparse
import dataclasses
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from dotenv import dotenv_values

from openai_codex import ApprovalMode, Codex, CodexConfig, Sandbox
from openai_codex.models import UnknownNotification

# resolve_trials_dir is shared with run_claude.py so both map a project folder
# to tasks/<task>/trials/ the same way (longest-prefix task match). AGENT_PROMPT
# is the unified prompt, shared so claude and codex receive byte-identical text.
# add_duckloop_args / setup_duckloop_variant are defined in tasks/runner.py and
# re-exported by run_claude.py, so all three entry points share identical
# opt-in --duckloop variant wiring.
from run_claude import (
    AGENT_PROMPT,
    build_agent_prompt,
    HARD_TIMEOUT_S,
    add_duckloop_args,
    duckloop_agent_env,
    duckloop_paths,
    fold_wrap_loop_events,
    resolve_trials_dir,
    setup_duckloop_variant,
)
# wrap_pool_pertable_pg (PostgreSQL) hooks; tasks/ is on sys.path via run_claude.
from runner import adapt_agent_prompt, pg_cleanup  # noqa: E402

REPO_ROOT = Path(__file__).parent
TRACES_DIR = REPO_ROOT / "traces"
PARSE_TRACE = REPO_ROOT / "parse_trace.py"
ENV_FILE = REPO_ROOT / ".env"

# Env var (read from .env) holding the API key that Codex reads at runtime.
# This is a fixed *carrier* var name: whichever provider we select (Arena or
# OpenAI), its key is placed into the subprocess env under this name and Codex
# resolves it via the provider's env_key. The Codex provider *id* is namespaced
# per-provider below (never the reserved built-in "openai").
API_KEY_VAR = "OPENAI_API_KEY"
# Default base URL when no explicit base is set in .env.
DEFAULT_API_BASE = "https://api.openai.com/v1"


def _resolve_provider(env_vals: dict) -> dict:
    """Pick the codex model provider from .env, preferring Arena when its
    credentials are present and falling back to OpenAI otherwise.

    "Arena default + OpenAI fallback": if both ARENA_API_KEY and ARENA_API_BASE
    are set we route codex through Arena (to spend the Arena credit); if either
    is missing we transparently fall back to the OpenAI key/base. Nothing else
    in the pipeline changes.

    Returns a dict with:
      label      — short provider name, used for the Codex provider id + logging
      api_key    — the key to hand Codex (via the API_KEY_VAR carrier env var)
      api_base   — OpenAI-compatible base URL
      wire_api   — "responses" | "chat"; Arena gateways usually speak "chat",
                   OpenAI direct speaks "responses". Overridable per provider.
      model_map  — optional model-id override applied *inside* this script so
                   the runner can keep passing its canonical id (e.g. gpt-5.5,
                   which its per-scale budget logic keys on) while Arena receives
                   whatever id Arena actually exposes.
    """
    arena_key = env_vals.get("ARENA_API_KEY")
    # Default the base to Arena's documented gateway root; still overridable.
    arena_base = env_vals.get("ARENA_API_BASE") or "https://api.preview.arena.ai/v1"
    if arena_key:
        return {
            "label": "arena",
            "api_key": arena_key,
            "api_base": arena_base,
            # Arena Gateway speaks the OpenAI Responses API (per its Codex docs),
            # same wire protocol Codex uses against OpenAI direct.
            "wire_api": env_vals.get("ARENA_WIRE_API", "responses"),
            "model_map": env_vals.get("ARENA_MODEL"),
            # Gateway-required provider flags (from Arena's Codex docs):
            #   requires_openai_auth=false — auth is the bearer key, not a login
            #   supports_websockets=false  — MANDATORY: otherwise Codex probes a
            #     WebSocket endpoint the gateway rejects and STALLS every turn.
            "extra": {
                "requires_openai_auth": "false",
                "supports_websockets": "false",
            },
        }
    return {
        "label": "openai",
        "api_key": env_vals.get("OPENAI_API_KEY"),
        "api_base": env_vals.get("OPENAI_API_BASE") or DEFAULT_API_BASE,
        "wire_api": env_vals.get("OPENAI_WIRE_API", "responses"),
        "model_map": None,
        "extra": {},
    }


def _descendant_pids(root_pid: int) -> list[int]:
    """Every descendant PID of ``root_pid`` (breadth-first, parents before kids),
    read from /proc so we need no psutil dependency.

    Used by the hard-timeout watchdog: the Codex SDK spawns the ``codex`` binary
    (and its sandbox helpers) as CHILDREN of this process, so killing our own
    descendants tears down the agent tree without touching this process or its
    caller (runner.py, which is our PARENT — never a descendant)."""
    children: dict[int, list[int]] = {}
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/stat") as f:
                data = f.read()
            # comm (field 2) may contain spaces/parens; ppid is the 2nd field
            # after the closing ')'. Parse from the right of that paren.
            ppid = int(data[data.rfind(")") + 2:].split()[1])
        except (OSError, ValueError, IndexError):
            continue
        children.setdefault(ppid, []).append(int(entry))
    out, stack = [], [root_pid]
    while stack:
        pid = stack.pop()
        for child in children.get(pid, []):
            out.append(child)
            stack.append(child)
    return out


def _kill_descendants(root_pid: int, sig=signal.SIGKILL) -> int:
    """SIGKILL every descendant of ``root_pid`` (deepest first). Returns the
    number signalled. Never signals ``root_pid`` itself."""
    pids = _descendant_pids(root_pid)
    for pid in reversed(pids):
        try:
            os.kill(pid, sig)
        except (ProcessLookupError, PermissionError):
            pass
    return len(pids)


def utc_now_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


def serialize_payload(payload) -> dict:
    """Turn a Codex notification payload into a plain JSON-able dict."""
    if isinstance(payload, UnknownNotification):
        return dataclasses.asdict(payload)
    if hasattr(payload, "model_dump"):
        return payload.model_dump(by_alias=True, mode="json")
    try:
        return dataclasses.asdict(payload)
    except TypeError:
        return {"repr": repr(payload)}


def _clip(text, limit: int = 800) -> str:
    text = str(text)
    return text if len(text) <= limit else text[:limit] + f"… (+{len(text) - limit} chars)"


def _cx(d: dict, *keys, default=""):
    """First non-empty value among keys (snake_case / camelCase aliases)."""
    for k in keys:
        if isinstance(d, dict) and d.get(k) not in (None, ""):
            return d[k]
    return default


def render_codex_record(rec: dict) -> None:
    """Print one recorded Codex event live, interactive-style (mirrors the
    Claude renderer in run_claude.py: thinking / text / tool calls + output)."""
    method = rec.get("method", "")

    if method == "thread/started":
        print("● thread started")
        return

    if method == "item/completed":
        item = rec.get("item") or {}
        itype = item.get("type", "")
        if itype == "reasoning":
            txt = _cx(item, "text", "summary")
            if isinstance(txt, list):
                txt = "\n".join(str(x) for x in txt)
            if str(txt).strip():
                print(f"\n[thinking] {_clip(txt)}")
        elif itype == "agentMessage":
            txt = _cx(item, "text")
            if str(txt).strip():
                print(f"\n{txt}")
        elif itype == "commandExecution":
            print(f"\n● Bash({_clip(_cx(item, 'command'), 200)})")
            out = _cx(item, "aggregatedOutput", "aggregated_output", "output")
            if str(out).strip():
                code = _cx(item, "exitCode", "exit_code", default="0")
                tag = "result" if str(code) in ("0", "") else "error"
                print(f"  ⎿ [{tag}] {_clip(out, 800)}")
        elif itype == "fileChange":
            print(f"\n● FileChange({_clip(_cx(item, 'changes', default=''), 200)})")
        elif itype == "mcpToolCall":
            print(f"\n● mcp:{_cx(item, 'tool', default='?')}"
                  f"({_clip(_cx(item, 'arguments', default=''), 200)})")
        elif itype in ("webSearch", "web_search_call"):
            print(f"\n● WebSearch({_clip(_cx(item, 'action', default=''), 200)})")
        elif itype == "error":
            print(f"\n● [error] {_clip(_cx(item, 'message', 'error'), 800)}")
        return

    if method == "turn/completed":
        turn = rec.get("turn") or {}
        status = turn.get("status")
        status = status.get("value") if isinstance(status, dict) else status
        print(f"\n● done  status={status}")
        return

    if method == "sdk/error":
        print(f"\n● [sdk error] {rec.get('error', '')}")


def archive_run_codex(folder: Path, trace_src: Path, final_response, run_name: str) -> None:
    """Post-run pipeline mirroring run_claude.archive_run, for codex.

    1. Copy ``trace_src`` (Codex's native rollout) -> <project>/raw_trace.jsonl
       (the per-run synthesized <name>.jsonl copy is kept too, see main()).
    2. Run parse_trace.py (rollout-aware) on it -> <project>/time.txt, then append
       the final response.
    3. Delete db.duckdb.
    4. Copy the project dir under tasks/<task>/trials/.
    5. Move the project dir under <parent>/projects/.
    """
    folder = folder.resolve()

    # wrap_pool_pertable_pg: stop the trial's PostgreSQL queries (a killed agent
    # leaves them running in the server) and drop leftover scratch schemas.
    # No-op for every other run.
    pg_cleanup(folder)

    # Fold the wrap layout's sandbox-written loop log (work/.loop_events.jsonl)
    # into <folder>/duckloop_events.jsonl before archiving. No-op otherwise.
    fold_wrap_loop_events(folder)

    raw_trace = folder / "raw_trace.jsonl"
    shutil.copy2(trace_src, raw_trace)
    print(f"[{run_name}] trace -> {raw_trace}")

    # parse_trace.py's rollout support is new and we don't yet have much
    # experience with the variety of real rollouts, so never let a parse failure
    # break the archive: on error, still write time.txt with the final answer.
    time_txt = folder / "time.txt"
    latency, parse_err = "", ""
    try:
        proc = subprocess.run(
            [sys.executable, str(PARSE_TRACE), str(raw_trace), "-o", str(folder / "raw_trace.html")],
            capture_output=True, text=True,
        )
        latency = "".join(
            line + "\n" for line in proc.stdout.splitlines()
            if not line.startswith("Written → ")
        )
        if proc.returncode != 0 or proc.stderr.strip():
            parse_err = proc.stderr.strip()
    except Exception as e:
        parse_err = f"{type(e).__name__}: {e}"
        print(f"[{run_name}] WARNING: parse_trace.py failed: {parse_err}")
    with open(time_txt, "w") as tf:
        tf.write(f"$ python {PARSE_TRACE} {raw_trace}\n")
        tf.write(latency)
        if parse_err:
            tf.write(f"\n[parse_trace error]\n{parse_err}\n")
        tf.write("\n" + (final_response or "").rstrip() + "\n")
    print(f"[{run_name}] latency + final answer -> {time_txt}")

    # Drop the full DB before archiving. The wrap variant keeps it in work/;
    # other variants keep it at the folder root.
    for db in (folder / "db.duckdb", folder / "work" / "db.duckdb"):
        if db.exists():
            db.unlink()
            print(f"[{run_name}] removed {db}")

    trials_dst = resolve_trials_dir(folder)
    if trials_dst is not None:
        trials_dst.parent.mkdir(parents=True, exist_ok=True)
        if trials_dst.exists():
            shutil.rmtree(trials_dst)
        shutil.copytree(folder, trials_dst)
        print(f"[{run_name}] copied -> {trials_dst}")
    else:
        print(f"[{run_name}] WARNING: no matching task for '{folder.name}'; skipping trials/ copy")

    projects_dir = folder.parent / "projects"
    projects_dir.mkdir(parents=True, exist_ok=True)
    moved = projects_dir / folder.name
    if folder.parent.name == "projects":
        print(f"[{run_name}] already under projects/; not moving")
    else:
        if moved.exists():
            shutil.rmtree(moved)
        shutil.move(str(folder), str(moved))
        print(f"[{run_name}] moved -> {moved}")


def _bundled_codex_binary() -> Path | None:
    """Locate the codex runtime binary (the one the SDK spawns)."""
    try:
        from codex_cli_bin import bundled_codex_path
        return Path(bundled_codex_path())
    except Exception:
        exe = shutil.which("codex")
        return Path(exe) if exe else None


def _make_sandbox_helper_bin(codex_home: Path) -> Path | None:
    """Expose the codex binary under the name ``codex-linux-sandbox`` inside
    ``CODEX_HOME/bin`` and return that dir (to prepend to the codex process
    PATH), or ``None`` if the binary can't be found.

    Codex's sandboxed *interactive/PTY* ("unified exec", ``tty:true``) path
    spawns a helper named ``codex-linux-sandbox`` by searching PATH. The pip
    ``codex_cli_bin`` layout ships only ``bin/codex``, so without that name the
    tty exec is rejected ("Unable to spawn codex-linux-sandbox") and a program
    that blocks on ``input()`` cannot be answered live. It is the SAME binary
    (argv[0] multicall dispatch), so a symlink under that name suffices. Scoping
    it to CODEX_HOME keeps this per-run — no global side effect."""
    codex_bin = _bundled_codex_binary()
    if codex_bin is None or not Path(codex_bin).exists():
        print("[codex] WARNING: could not locate the codex binary to alias as "
              "codex-linux-sandbox; interactive (tty) exec / blocking input() "
              "may be unavailable under the sandbox.")
        return None
    bin_dir = codex_home / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    helper = bin_dir / "codex-linux-sandbox"
    if not helper.exists():
        helper.symlink_to(Path(codex_bin))
    return bin_dir


def main():
    parser = argparse.ArgumentParser(description="Run a Codex agent and capture its full trace.")
    parser.add_argument("folder", type=Path, help="Project directory to run Codex in (must contain task.md)")
    parser.add_argument("--name", required=True, help="Run name (used as trace filename)")
    parser.add_argument("--model", default="gpt-5.5", help="Model to use (e.g. gpt-5.5)")
    parser.add_argument("--python-only", action="store_true", help="Deprecated/inert: accepted for backward compatibility but no longer changes the prompt")
    parser.add_argument("--sf", default=None, help="Deprecated/inert: accepted for backward compatibility but no longer changes the prompt (the 24GB memory note is now always included)")
    parser.add_argument("--hard-timeout-s", type=int, default=HARD_TIMEOUT_S,
                        help="Hard wall-clock cap for the whole agent run in seconds "
                             f"(default {HARD_TIMEOUT_S}). On the deadline the codex "
                             "subprocess tree is SIGKILLed and the partial trial "
                             "archived. Set <= 0 to disable.")
    add_duckloop_args(parser)
    args = parser.parse_args()

    if not args.folder.is_dir():
        print(f"Error: '{args.folder}' is not a directory", file=sys.stderr)
        sys.exit(1)
    folder = args.folder.resolve()
    # task.md is at the folder root normally, or under work/ for an
    # already-prepared wrap layout (agent cwd = work/). Accept either.
    if not (folder / "task.md").is_file() and not (folder / "work" / "task.md").is_file():
        print(f"Error: '{folder / 'task.md'}' (or work/task.md) not found", file=sys.stderr)
        sys.exit(1)

    # Opt-in: set up a duckloop variant in the project dir before the run
    # (assemble duckloop/, build the sample DB, append the README to task.md).
    if args.duckloop:
        setup_duckloop_variant(
            folder, args.duckloop,
            sample_ratio=args.sample_ratio,
            min_rows=args.sample_min_rows,
            max_rows=args.sample_max_rows,
            sf=args.sf,
            ratio_large=args.sample_ratio_large,
            min_rows_large=args.sample_min_rows_large,
            max_rows_large=args.sample_max_rows_large,
        )

    # --- Credentials from .env (kept out of os.environ / the trace) ---
    # Prefer Arena (spend the Arena credit) when its creds are present; else fall
    # back to the OpenAI key/base. See _resolve_provider.
    env_vals = dotenv_values(ENV_FILE)
    provider = _resolve_provider(env_vals)
    api_key = provider["api_key"]
    api_base = provider["api_base"]
    wire_api = provider["wire_api"]
    # Codex provider *id*: namespace per provider ("openai" is a reserved
    # built-in and cannot be overridden).
    PROVIDER = f"{provider['label']}-custom"
    if not api_key:
        want = "ARENA_API_KEY/ARENA_API_BASE or OPENAI_API_KEY"
        print(f"Error: no API key resolved ({want}) in {ENV_FILE}", file=sys.stderr)
        sys.exit(1)
    # The runner passes a canonical model id (e.g. gpt-5.5) that its per-scale
    # budget logic keys on; if the selected provider exposes a different id,
    # remap it here so the runner stays untouched.
    effective_model = provider["model_map"] or args.model

    # Unified prompt, identical across run_claude.py / run_codex.py / runner.py
    # (see AGENT_PROMPT + build_agent_prompt in run_claude.py). The task.md (and,
    # for duckloop, the loop_augmented_duckdb.md interface doc) are inlined into
    # the prompt and then REMOVED from the agent's working directory. The header
    # already includes the read-confinement access note and the always-on 24GB
    # DuckDB memory note. --python-only and --sf are accepted for backward
    # compatibility but no longer alter the prompt.
    prompt = adapt_agent_prompt(folder, build_agent_prompt(folder))

    TRACES_DIR.mkdir(exist_ok=True)
    out_file = TRACES_DIR / f"{args.name}.jsonl"

    session_id = str(uuid.uuid4())

    # Isolated CODEX_HOME so the agent never touches the user's global Codex
    # config/auth/history (best-effort read confinement, parallel to run_claude's
    # deny rules on ~/.claude and ~/ParallelAgents).
    codex_home = Path(tempfile.mkdtemp(prefix=f"codex-home-{args.name}-"))

    # Expose the codex binary as `codex-linux-sandbox` on the codex process PATH
    # (scoped to CODEX_HOME) so the sandboxed interactive/PTY exec can spawn —
    # enabling blocking `input()` under the workspace-write sandbox. See
    # _make_sandbox_helper_bin.
    sandbox_bin_dir = _make_sandbox_helper_bin(codex_home)

    # Build the local Codex runtime config:
    #   - synthesize an OpenAI-compatible model provider from .env (OpenAI key)
    #   - env_key tells Codex to read the API key from the subprocess env var
    #   - network_access=true: required here because the OS sandbox (bubblewrap)
    #     can't create an isolated loopback net namespace inside this restricted
    #     container (RTM_NEWADDR: Operation not permitted). Writes are still
    #     confined to the workspace by landlock; this only shares the host net
    #     namespace. (run_claude.py likewise doesn't block bash network access.)
    #   - exclude_slash_tmp / exclude_tmpdir_env_var drop /tmp and $TMPDIR from
    #     the default writable roots, so writes are confined to the working dir
    #     only (parity with run_claude.py, which allows Write/Edit only under the
    #     project folder).
    config_overrides = [
        f'model_providers.{PROVIDER}.name="{PROVIDER}"',
        f'model_providers.{PROVIDER}.base_url="{api_base}"',
        f'model_providers.{PROVIDER}.env_key="{API_KEY_VAR}"',
        f'model_providers.{PROVIDER}.wire_api="{wire_api}"',
        # Provider-specific gateway flags (bare TOML booleans, no quotes). Empty
        # for OpenAI-direct; Arena sets requires_openai_auth=false and the
        # MANDATORY supports_websockets=false (see _resolve_provider).
        *(f"model_providers.{PROVIDER}.{k}={v}" for k, v in provider["extra"].items()),
        "sandbox_workspace_write.network_access=true",
        "sandbox_workspace_write.exclude_slash_tmp=true",
        "sandbox_workspace_write.exclude_tmpdir_env_var=true",
    ]
    # Optional fixed reasoning effort (env CODEX_REASONING_EFFORT, e.g. "high");
    # unset -> Codex's default for the model.
    reasoning_effort = os.environ.get("CODEX_REASONING_EFFORT") or None
    if reasoning_effort:
        config_overrides.append(f'model_reasoning_effort="{reasoning_effort}"')
    # Agent cwd: for the wrap variant this is <folder>/work (the sample, the
    # duckloop package, and all traces stay in <folder>, outside the agent's cwd).
    # For other variants it is <folder> itself. Artifacts always live in <folder>.
    agent_cwd, _artifact_dir = duckloop_paths(folder, args.duckloop)

    codex_config = CodexConfig(
        cwd=str(agent_cwd),
        config_overrides=config_overrides,
        env={
            API_KEY_VAR: api_key,
            "CODEX_HOME": str(codex_home),
            # Prepend CODEX_HOME/bin (holding the codex-linux-sandbox alias) so
            # the sandboxed interactive/PTY exec can find its helper. Prepend to
            # the inherited PATH rather than clobbering it.
            **({"PATH": f"{sandbox_bin_dir}{os.pathsep}{os.environ.get('PATH', '')}"}
               if sandbox_bin_dir else {}),
            # The transparent-wrapper duckloop variant needs the project dir on
            # PYTHONPATH so its sitecustomize.py runs at interpreter startup and
            # rebinds `import duckdb` to the sample-backed wrapper. No-op ({})
            # for other variants / non-duckloop runs.
            **duckloop_agent_env(folder, args.duckloop),
        },
    )

    records: list = []
    # Incremental run-file: each event is appended + flushed live to the project
    # folder (co-located with the future raw_trace.jsonl) so that a HARD kill —
    # e.g. the memory monitor SIGKILLing the tree for exceeding the budget — still
    # leaves a usable <name>.jsonl sibling. parse_trace.py reads it for accurate
    # item/started↔item/completed timing (it cannot get that from the rollout).
    # On a clean finish this file is overwritten by the canonical, metadata-first
    # copy written at the end of main(), so successful runs are byte-identical to
    # before.
    run_file = folder / f"{args.name}.jsonl"
    run_fh = open(run_file, "w")
    summary = {
        "thread_id": None,
        "turn_id": None,
        "status": None,
        "error": None,
        "final_response": None,
        "usage": None,
        "started_at": None,
        "completed_at": None,
        "duration_ms": None,
    }

    def record_event(ev) -> None:
        body = serialize_payload(ev.payload)
        rec = {
            "recordType": "event",
            "seq": len(records),
            "time": utc_now_iso(),
            "method": ev.method,
            **body,
        }
        records.append(rec)
        # Persist immediately so the trace survives a hard kill (see run_file above).
        run_fh.write(json.dumps(rec) + "\n")
        run_fh.flush()
        # Pull the bits we want to surface in the metadata header.
        if ev.method == "thread/started" and isinstance(body, dict):
            summary["thread_id"] = (body.get("thread") or {}).get("id") or body.get("threadId")
        elif ev.method == "thread/tokenUsage/updated":
            summary["usage"] = body.get("tokenUsage") or body.get("token_usage")
        elif ev.method == "item/completed":
            item = body.get("item") or {}
            if item.get("type") == "agentMessage" and item.get("text"):
                # Last final-answer agent message wins; fall back to any agent message.
                if item.get("phase") in ("finalAnswer", "final_answer", None):
                    summary["final_response"] = item.get("text")
        elif ev.method == "turn/completed":
            turn = body.get("turn") or {}
            summary["turn_id"] = turn.get("id")
            summary["status"] = (turn.get("status") or {}).get("value") if isinstance(turn.get("status"), dict) else turn.get("status")
            summary["error"] = turn.get("error")
            summary["started_at"] = turn.get("startedAt") or turn.get("started_at")
            summary["completed_at"] = turn.get("completedAt") or turn.get("completed_at")
            summary["duration_ms"] = turn.get("durationMs") or turn.get("duration_ms")

    _model_note = "" if effective_model == args.model else f" (as {effective_model})"
    print(f"[{args.name}] starting model={args.model}{_model_note} "
          f"reasoning_effort={reasoning_effort or 'default'} "
          f"provider={PROVIDER} base={api_base} wire_api={wire_api} (trace -> {out_file})")
    start_time = datetime.now(tz=timezone.utc)
    exit_code = 0

    # Sandbox mode: default workspace-write (OS sandbox confines writes to cwd).
    # Overridable via CODEX_SANDBOX env ('read-only' | 'workspace-write' |
    # 'full-access') for one-off experiments (e.g. full-access removes the
    # bubblewrap confinement — full disk + network). Unknown/empty -> default.
    _sandbox = {s.value: s for s in Sandbox}.get(
        os.environ.get("CODEX_SANDBOX", "").strip(), Sandbox.workspace_write)

    # Hard wall-clock cap: a watchdog thread SIGKILLs the codex subprocess tree
    # (our descendants) after args.hard_timeout_s. Killing the child makes the
    # blocking turn.stream() iterator raise (broken pipe / closed connection),
    # which the except below catches, so control falls through to the normal
    # archive path — the partial trial is saved exactly as on a clean finish.
    timed_out = threading.Event()

    def _hard_timeout():
        timed_out.set()
        n = _kill_descendants(os.getpid())
        print(f"\n[{args.name}] HARD TIMEOUT: run exceeded {args.hard_timeout_s}s; "
              f"SIGKILLed {n} codex subprocess(es)", file=sys.stderr)

    watchdog = (threading.Timer(args.hard_timeout_s, _hard_timeout)
                if args.hard_timeout_s > 0 else None)
    if watchdog is not None:
        watchdog.daemon = True
        watchdog.start()

    try:
        with Codex(config=codex_config) as codex:
            thread = codex.thread_start(
                model=effective_model,
                model_provider=PROVIDER,
                # deny_all: never escalate beyond the sandbox.
                sandbox=_sandbox,
                approval_mode=ApprovalMode.deny_all,
            )
            turn = thread.turn(prompt)
            for ev in turn.stream():
                record_event(ev)
                render_codex_record(records[-1])   # print each event live
    except Exception as e:
        exit_code = 1
        err = (f"hard timeout after {args.hard_timeout_s}s"
               if timed_out.is_set() else f"{type(e).__name__}: {e}")
        records.append({
            "recordType": "event",
            "seq": len(records),
            "time": utc_now_iso(),
            "method": "sdk/error",
            "error": err,
        })
        print(f"[{args.name}] {'timed out' if timed_out.is_set() else 'error'}: "
              f"{err}", file=sys.stderr)
    finally:
        if watchdog is not None:
            watchdog.cancel()
        # Belt-and-suspenders: if we timed out, make sure no codex child lingers.
        if timed_out.is_set():
            _kill_descendants(os.getpid())
        # Flush + close the incremental run-file. (On a hard SIGKILL this never
        # runs, but every record was already flushed as it streamed, so the
        # on-disk file is intact up to the kill point.)
        run_fh.close()

    end_time = datetime.now(tz=timezone.utc)
    if timed_out.is_set():
        summary["status"] = summary["status"] or "timed_out"
    if summary["status"] == "failed":
        exit_code = exit_code or 1

    metadata = {
        "recordType": "metadata",
        "agent": "codex",
        "run_name": args.name,
        "session_id": session_id,
        "model": args.model,
        "effective_model": effective_model,
        "model_provider": PROVIDER,
        "api_base": api_base,
        "wire_api": wire_api,
        "folder": str(folder),
        "prompt": prompt,
        "sandbox": _sandbox.value,
        "approval_mode": ApprovalMode.deny_all.value,
        "python_only": args.python_only,
        "timed_out": timed_out.is_set(),
        "hard_timeout_s": args.hard_timeout_s,
        "start_time": start_time.isoformat(),
        "end_time": end_time.isoformat(),
        "duration_s": round((end_time - start_time).total_seconds(), 2),
        "exit_code": exit_code,
        "thread_id": summary["thread_id"],
        "turn_id": summary["turn_id"],
        "status": summary["status"],
        "turn_error": summary["error"],
        "final_response": summary["final_response"],
        "usage": summary["usage"],
    }

    with open(out_file, "w") as f:
        f.write(json.dumps(metadata) + "\n")
        for record in records:
            f.write(json.dumps(record) + "\n")

    # Keep a copy of OUR synthesized event trace alongside the outputs.
    folder_copy = folder / out_file.name
    shutil.copy(out_file, folder_copy)

    event_count = sum(1 for r in records if r["recordType"] == "event")
    print(f"[{args.name}] saved {event_count} events -> {out_file} (copy -> {folder_copy}) (status={summary['status']})")

    # raw_trace.jsonl should be Codex's OWN native rollout — the verbatim session
    # file the runtime writes under CODEX_HOME/sessions/, with no synthesis from
    # us. Locate it before discarding CODEX_HOME; fall back to the synthesized
    # trace only if it's somehow missing.
    rollouts = sorted(codex_home.rglob("rollout-*.jsonl"),
                      key=lambda p: p.stat().st_mtime, reverse=True)
    if rollouts:
        trace_src = rollouts[0]
        print(f"[{args.name}] native rollout -> raw_trace.jsonl ({trace_src.name})")
    else:
        trace_src = out_file
        print(f"[{args.name}] WARNING: native rollout not found under CODEX_HOME; "
              f"raw_trace.jsonl falls back to the synthesized trace")

    # Post-run: assemble trial artifacts (raw_trace.jsonl + time.txt), drop the
    # db, copy into tasks/<task>/trials/, and move the project under projects/.
    # Runs before CODEX_HOME is removed, so the rollout (trace_src) is readable.
    archive_run_codex(folder, trace_src, summary["final_response"], args.name)

    # The isolated CODEX_HOME held the per-run session/rollout scratch; the
    # rollout is now copied into the project, so discard the rest.
    shutil.rmtree(codex_home, ignore_errors=True)

    sys.exit(exit_code)


if __name__ == "__main__":
    main()
