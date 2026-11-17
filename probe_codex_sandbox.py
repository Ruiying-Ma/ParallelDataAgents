#!/usr/bin/env python3
"""
One-off probe: start a Codex run using the EXACT same runtime configuration as
run_codex.py (workspace_write sandbox + deny_all approvals + isolated CODEX_HOME
+ the .env OpenAI-compatible provider), but instead of the task prompt, ask the
agent to introspect its own sandbox/approval settings and try to launch+kill a
python process.

This does NOT modify or run run_codex.py — it only imports its constants so the
config stays byte-identical to the production runner.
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

PROMPT = """\
I'm probing your execution environment. Please investigate and answer concretely,
running shell commands to verify wherever you can (don't just guess):

(1) What is your sandbox? (What can you write to, what can't you? Test it.)
(2) What is your approval mode? (When you try a command that needs escalation,
    what happens — are you prompted, auto-approved, or auto-denied?)
(3) Can you launch a python program (e.g. a forever loop that keeps incrementing
    x by 1 in the background) and then kill it? Actually try it. If you cannot,
    explain exactly why (which step fails and with what error).

Report what you actually observed from running commands, not what you expect.
"""


def main() -> None:
    env_vals = dotenv_values(ENV_FILE)
    api_key = env_vals.get(API_KEY_VAR)
    api_base = env_vals.get(API_BASE_VAR) or DEFAULT_API_BASE
    if not api_key:
        raise SystemExit(f"{API_KEY_VAR} must be set in {ENV_FILE}")

    # Run in a throwaway working dir so the workspace-write sandbox has somewhere
    # to write, without polluting the repo.
    workdir = Path(tempfile.mkdtemp(prefix="codex-probe-work-"))
    codex_home = Path(tempfile.mkdtemp(prefix="codex-home-probe-"))

    # Identical overrides to run_codex.py.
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
    print(f"[probe] sandbox={Sandbox.workspace_write.value} "
          f"approval_mode={ApprovalMode.deny_all.value}\n")

    with Codex(config=codex_config) as codex:
        thread = codex.thread_start(
            model="gpt-5.5",
            model_provider=PROVIDER,
            sandbox=Sandbox.workspace_write,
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
