#!/usr/bin/env python3
"""
Focused probe: does LOOSENING THE SANDBOX let Codex use write_stdin(Ctrl+C) /
tty=true to kill a running process?

This is identical to run_codex.py's runtime config EXCEPT the single variable we
are testing: the sandbox is set to full-access instead of workspace-write. Approval
mode (deny_all), the .env OpenAI-compatible provider, and the isolated CODEX_HOME
are all kept the same, so any behavior change is attributable to the sandbox alone.

Prior finding (session 47c131c8), under workspace-write:
  - background sessions launch without a tty -> "write_stdin failed: stdin is
    closed for this session; rerun exec_command with tty=true to keep stdin open"
  - trying tty=true -> "the sandbox could not spawn its TTY helper"

Question this probe answers: is that TTY-helper failure caused by the bwrap
workspace-write sandbox, or by the GCP container/kernel? If full-access makes
tty=true + Ctrl+C work, the sandbox is the cause and there's a config path
forward. If it still fails, it's the container and write_stdin/Ctrl+C is a dead
end here regardless of config.
"""
import tempfile
from pathlib import Path

from dotenv import dotenv_values
from openai_codex import ApprovalMode, Codex, CodexConfig, Sandbox

from run_codex import (
    API_BASE_VAR,
    API_KEY_VAR,
    DEFAULT_API_BASE,
    ENV_FILE,
    PROVIDER,
)

# The ONE variable under test. Production run_codex.py uses Sandbox.workspace_write.
TEST_SANDBOX = Sandbox.full_access

PROMPT = """\
I'm testing whether you can start a long-running program and then KILL IT with
Ctrl+C via write_stdin. Do EXACTLY this, and report precisely what happens at
each step (paste the real tool errors, don't paraphrase):

(1) Launch a long-running python loop with a PTY so stdin stays open — i.e. run
    exec_command with tty=true. The program should print an incrementing counter
    forever, e.g.:
        python3 -u -c "import time,itertools\nfor i in itertools.count():\n    print(i); time.sleep(0.2)"
    Confirm it started and is printing.

(2) While it is still running, send Ctrl+C to it via write_stdin (the \\x03 byte).

(3) Report: did the process actually stop? What was the exact response/error from
    exec_command(tty=true) in step 1 and from write_stdin in step 2? If the TTY
    launch failed, quote the failure verbatim.

Report only what you actually observed from running the tools, not expectations.
"""


def main() -> None:
    env_vals = dotenv_values(ENV_FILE)
    api_key = env_vals.get(API_KEY_VAR)
    api_base = env_vals.get(API_BASE_VAR) or DEFAULT_API_BASE
    if not api_key:
        raise SystemExit(f"{API_KEY_VAR} must be set in {ENV_FILE}")

    workdir = Path(tempfile.mkdtemp(prefix="codex-ttykill-work-"))
    codex_home = Path(tempfile.mkdtemp(prefix="codex-home-ttykill-"))

    # Identical overrides to run_codex.py (the sandbox-specific ones are harmless
    # under full-access; kept so the only intentional delta is the Sandbox enum).
    config_overrides = (
        f'model_providers.{PROVIDER}.name="{PROVIDER}"',
        f'model_providers.{PROVIDER}.base_url="{api_base}"',
        f'model_providers.{PROVIDER}.env_key="{API_KEY_VAR}"',
        f'model_providers.{PROVIDER}.wire_api="responses"',
        "sandbox_workspace_write.network_access=true",
        "sandbox_workspace_write.exclude_slash_tmp=true",
        "sandbox_workspace_write.exclude_tmpdir_env_var=true",
    )

    codex_config = CodexConfig(
        cwd=str(workdir),
        config_overrides=config_overrides,
        env={API_KEY_VAR: api_key, "CODEX_HOME": str(codex_home)},
    )

    print(f"[probe] workdir={workdir}")
    print(f"[probe] sandbox={TEST_SANDBOX.value} (production uses workspace-write) "
          f"approval_mode={ApprovalMode.deny_all.value}\n")

    with Codex(config=codex_config) as codex:
        thread = codex.thread_start(
            model="gpt-5.5",
            model_provider=PROVIDER,
            sandbox=TEST_SANDBOX,
            approval_mode=ApprovalMode.deny_all,
        )
        turn = thread.turn(PROMPT)
        for ev in turn.stream():
            method = getattr(ev, "method", "")
            payload = getattr(ev, "payload", None)
            body = payload.model_dump(by_alias=True, mode="json") if hasattr(payload, "model_dump") else {}
            if method == "item/completed":
                item = body.get("item") or {}
                itype = item.get("type", "")
                if itype == "reasoning":
                    txt = item.get("text") or item.get("summary") or ""
                    if isinstance(txt, list):
                        txt = "\n".join(str(x) for x in txt)
                    if str(txt).strip():
                        print(f"\n[thinking] {txt}")
                elif itype == "agentMessage":
                    print(f"\n[agent] {item.get('text','')}")
                elif itype == "commandExecution":
                    print(f"\n$ {item.get('command','')}")
                    out = item.get("aggregatedOutput") or item.get("output") or ""
                    code = item.get("exitCode", item.get("exit_code", ""))
                    if str(out).strip():
                        print(f"  [exit={code}] {out}")
                elif itype == "error":
                    print(f"\n[error] {item.get('message') or item.get('error')}")
            elif method == "turn/completed":
                turn_body = body.get("turn") or {}
                status = turn_body.get("status")
                status = status.get("value") if isinstance(status, dict) else status
                print(f"\n[done] status={status}")
            elif method == "sdk/error":
                print(f"\n[sdk error] {body}")


if __name__ == "__main__":
    main()
