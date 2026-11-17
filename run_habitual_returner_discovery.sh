#!/usr/bin/env bash
#
# Single-config experiment run for the `habitual_returner_discovery` task.
#
# Config (follows run_experiments_all.sh conventions):
#   agent          : codex (model gpt-5.5)
#   vanilla prompt : cmpr_eff
#   scale factor   : 10
#   run_id         : 0
#   --bash-default-timeout-ms 30000 : Claude-only; codex ignores it (the runner
#                    does not forward it to run_codex.py). Passed anyway for a
#                    single consistent command line.
#
# Auth: codex reads OPENAI_API_KEY (+ OPENAI_API_BASE) from ParallelAgents/.env.
#
# Output: tasks/habitual_returner_discovery/trials/<project>/
#         and ~/paragent_projects/projects/<project>/

set -uo pipefail

# Repo root = directory of this script.
cd "$(dirname "$(readlink -f "$0")")"

# ── knobs ──────────────────────────────────────────────────────────────────────
TASK=habitual_returner_discovery
RUN_IDS=(0)

CODEX_MODEL="gpt-5.5"

SFS=(10)
PROMPTS=(cmpr_eff)

BASH_DEFAULT_TIMEOUT_MS=30000        # 30s; claude-only (codex ignores it)

# ── runner ───────────────────────────────────────────────────────────────────--
declare -a FAILED=()

run_one() {
  local task="$1" agent="$2" model="$3" sf="$4" prompt="$5" run_id="$6"
  local run_py="tasks/${task}/run.py"
  local tag="run_id=${run_id} task=${task} agent=${agent} model=${model} sf=${sf} vanilla-prompt=${prompt}"

  # ── skip already-done experiments (run_id=0 only) ────────────────────────────
  if [ "$run_id" = "0" ]; then
    local trials_prefix="tasks/${task}/trials/${task}_vanilla_${prompt}_sf${sf}_${model}_"
    shopt -s nullglob
    local existing=( "${trials_prefix}"* )
    shopt -u nullglob
    if [ "${#existing[@]}" -gt 0 ]; then
      echo ""
      echo ">>> SKIP (trials already exist, run_id=0): ${tag}"
      echo "    found: ${existing[0]##*/}"
      return
    fi
  fi

  echo ""
  echo "========================================================================"
  echo ">>> $(date '+%F %T')  ${tag}"
  echo "========================================================================"
  python3 "$run_py" \
    --agent "$agent" \
    --mode vanilla \
    --vanilla-prompt "$prompt" \
    --sf "$sf" \
    --model "$model" \
    --run_id "$run_id" \
    --bash-default-timeout-ms "$BASH_DEFAULT_TIMEOUT_MS"
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "!!! FAILED (exit $rc): ${tag}"
    FAILED+=("${tag} (exit $rc)")
  fi
}

for run_id in "${RUN_IDS[@]}"; do
  for sf in "${SFS[@]}"; do
    for prompt in "${PROMPTS[@]}"; do
      run_one "$TASK" codex "$CODEX_MODEL" "$sf" "$prompt" "$run_id"
    done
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
