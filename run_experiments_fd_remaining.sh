#!/usr/bin/env bash
#
# Run the TWO remaining fd experiments that the full sweep (run_experiments_fd.sh)
# never reached: sf=100, agent=codex (gpt-5.5), for both vanilla prompts.
#
#   sf=100: codex/cmpr, codex/cmpr_eff
#
# Same fixed settings as the main sweep: --mode vanilla, --run_id 0,
# no --primitives, no --interactive.

set -uo pipefail

# Repo root = directory of this script.
cd "$(dirname "$(readlink -f "$0")")"

# ── knobs (must match run_experiments_fd.sh) ─────────────────────────────────────
TASK_NAME="fd"
RUN_ID=0
CODEX_MODEL="gpt-5.5"
SF=100
PROMPTS=(cmpr_eff)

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

for prompt in "${PROMPTS[@]}"; do
  run_one codex "$CODEX_MODEL" "$SF" "$prompt"
done

# ── summary ──────────────────────────────────────────────────────────────────--
echo ""
echo "========================================================================"
if [ "${#FAILED[@]}" -eq 0 ]; then
  echo "All remaining runs completed."
else
  echo "${#FAILED[@]} run(s) FAILED:"
  printf '  - %s\n' "${FAILED[@]}"
fi
echo "========================================================================"
