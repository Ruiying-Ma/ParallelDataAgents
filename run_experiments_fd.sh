#!/usr/bin/env bash
#
# Experiment sweep for the fd (functional-dependency discovery) task.
#
# Matrix:
#   agent         : claude (model claude-opus-4-7) and codex (model gpt-5.5)
#   vanilla prompt: cmpr  and  cmpr_eff
#   scale factor  : 1, 10, 100
#
# Order: outer loop over sf (1, then 10, then 100); within each sf, run all
# claude experiments first, then all codex experiments:
#   sf=1 : claude/cmpr, claude/cmpr_eff, codex/cmpr, codex/cmpr_eff
#   sf=10: ...same four...
#   sf=100: ...same four...
#
# Fixed settings: --mode vanilla, --run_id 0, no --primitives, no --interactive.
#
# NOTE: we do NOT set a custom Bash timeout -- claude uses Claude Code's built-in
# default (BASH_DEFAULT_TIMEOUT_MS=120000 / 2 min, BASH_MAX_TIMEOUT_MS=600000 /
# 10 min). At the default threshold a long command is pushed to a background shell
# (NOT killed, NOT an error): output streams to a file and the model is notified
# on completion / can poll it. We don't try to align this with codex: codex has
# no equivalent (its compiled default exec *yield* window is 10 s, a blocking
# yield + manual re-poll, not an async background push), so a matched number
# wouldn't match behavior.
#
# Sources for codex's 10 s default exec yield (verified for the installed codex
# 0.137.0-alpha.4 on this machine):
#   - default_exec_yield_time_ms() -> 10_000  (no MAX_YIELD_TIME_MS / clamp in this version):
#     https://github.com/openai/codex/blob/rust-v0.137.0-alpha.4/codex-rs/core/src/tools/handlers/unified_exec.rs
#   - same on main: https://github.com/openai/codex/blob/main/codex-rs/core/src/tools/handlers/unified_exec.rs
#   - the 30 s "MAX_YIELD_TIME_MS" clamp some sources mention is a DIFFERENT/older
#     version, not 0.137.0-alpha.4: https://github.com/openai/codex/issues/6715
# Claude Bash timeout semantics (BASH_DEFAULT_TIMEOUT_MS / BASH_MAX_TIMEOUT_MS):
#   - https://code.claude.com/docs/en/tools-reference.md  (Bash tool behavior)
#   - https://code.claude.com/docs/en/env-vars.md
#
# Auth: claude uses your Claude Code account / ANTHROPIC_API_KEY; codex reads
# OPENAI_API_KEY (+ OPENAI_API_BASE) from ParallelAgents/.env.
#
# Outputs (both agents delegate via runner.py --agent to run_claude.py / run_codex.py):
#   tasks/fd/trials/<project>/            (raw_trace.jsonl + time.txt + deliverables)
#   ~/paragent_projects/projects/<project>/   (db.duckdb deleted; no results/, no archive/)
#   traces/<run_name>.jsonl              (OTLP for claude / synthesized event log for codex)

set -uo pipefail

# Repo root = directory of this script.
cd "$(dirname "$(readlink -f "$0")")"

# ── knobs ──────────────────────────────────────────────────────────────────────
TASK_NAME="fd"                        # task name (selects tasks/<TASK_NAME>/run.py)
RUN_ID=0                              # run id (used in run_<id> / the agent --name; not in the trials path)

CLAUDE_MODEL="claude-opus-4-7"
CODEX_MODEL="gpt-5.5"

SFS=(1 10 100)
PROMPTS=(cmpr cmpr_eff)

RUN_PY="tasks/${TASK_NAME}/run.py"

# ── runner ───────────────────────────────────────────────────────────────────--
declare -a FAILED=()

run_one() {
  local agent="$1" model="$2" sf="$3" prompt="$4"
  local tag="agent=${agent} model=${model} sf=${sf} vanilla-prompt=${prompt}"
  echo ""
  echo "========================================================================"
  echo ">>> $(date '+%F %T')  ${tag}"
  echo "========================================================================"
  python3 "$RUN_PY" \
    --agent "$agent" \
    --mode vanilla \
    --vanilla-prompt "$prompt" \
    --sf "$sf" \
    --model "$model" \
    --run_id "$RUN_ID"
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "!!! FAILED (exit $rc): ${tag}"
    FAILED+=("${tag} (exit $rc)")
  fi
}

for sf in "${SFS[@]}"; do
  # all claude experiments for this sf, then all codex experiments
  for prompt in "${PROMPTS[@]}"; do
    run_one claude "$CLAUDE_MODEL" "$sf" "$prompt"
  done
  for prompt in "${PROMPTS[@]}"; do
    run_one codex "$CODEX_MODEL" "$sf" "$prompt"
  done
done

# ── summary ──────────────────────────────────────────────────────────────────--
echo ""
echo "========================================================================"
if [ "${#FAILED[@]}" -eq 0 ]; then
  echo "All runs completed."
else
  echo "${#FAILED[@]} run(s) FAILED:"
  printf '  - %s\n' "${FAILED[@]}"
fi
echo "========================================================================"
