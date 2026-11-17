#!/usr/bin/env bash
#
# Rerun ALL claude experiments for the correlated_pairs task.
#
# Claude-only subset of run_experiments.sh:
#   agent         : claude (model claude-opus-4-7)
#   vanilla prompt: cmpr  and  cmpr_eff
#   scale factor  : 1, 10, 100
#
# Order: outer loop over sf (1, then 10, then 100); within each sf run both
# vanilla prompts:
#   sf=1  : claude/cmpr, claude/cmpr_eff
#   sf=10 : ...same two...
#   sf=100: ...same two...
#
# Fixed settings: --mode vanilla, --run_id 1, no --primitives, no --interactive.
#
# NOTE: no custom Bash timeout -- claude uses Claude Code's built-in default
# (BASH_DEFAULT_TIMEOUT_MS=120000 / 2 min, BASH_MAX_TIMEOUT_MS=600000 / 10 min);
# a long command is pushed to a background shell rather than killed. See
# run_experiments.sh for the full rationale.
#
# Auth: claude uses your Claude Code account / ANTHROPIC_API_KEY.
#
# Outputs:
#   claude -> results/<task>/vanilla_<prompt>_sf<sf>/<model>/run_<run_id>/
#             tasks/<task>/trials/<project>/

set -uo pipefail

# Repo root = directory of this script.
cd "$(dirname "$(readlink -f "$0")")"

# ── knobs ──────────────────────────────────────────────────────────────────────
TASK_NAME="correlated_pairs"          # task name (selects tasks/<TASK_NAME>/run.py)
RUN_ID=1                              # run id (claude uses it in the results path)

CLAUDE_MODEL="claude-opus-4-7"

SFS=(1 10 100)
PROMPTS=(cmpr cmpr_eff)

RUN_PY="tasks/${TASK_NAME}/run.py"

# ── runner ───────────────────────────────────────────────────────────────────--
declare -a FAILED=()

run_one() {
  local model="$1" sf="$2" prompt="$3"
  local tag="agent=claude model=${model} sf=${sf} vanilla-prompt=${prompt}"
  echo ""
  echo "========================================================================"
  echo ">>> $(date '+%F %T')  ${tag}"
  echo "========================================================================"
  python3 "$RUN_PY" \
    --agent claude \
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
  for prompt in "${PROMPTS[@]}"; do
    run_one "$CLAUDE_MODEL" "$sf" "$prompt"
  done
done

# ── summary ──────────────────────────────────────────────────────────────────--
echo ""
echo "========================================================================"
if [ "${#FAILED[@]}" -eq 0 ]; then
  echo "All claude runs completed."
else
  echo "${#FAILED[@]} run(s) FAILED:"
  printf '  - %s\n' "${FAILED[@]}"
fi
echo "========================================================================"
