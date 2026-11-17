#!/usr/bin/env bash
#
# Run the remaining correlated_pairs experiments — the original sweep stopped
# mid-sf100 after claude/cmpr/sf100, and claude/cmpr_eff/sf10 failed (ran out of
# session credit). Cells to (re)run:
#   claude (claude-opus-4-7)  vanilla_cmpr_eff  sf10   (RE-RUN: prior run failed on credit)
#   claude (claude-opus-4-7)  vanilla_cmpr_eff  sf100
#   codex  (gpt-5.5)          vanilla_cmpr      sf100
#   codex  (gpt-5.5)          vanilla_cmpr_eff  sf100
#
# Each delegates via runner.py --agent to run_claude.py / run_codex.py, so output
# lands in tasks/<task>/trials/ + ~/paragent_projects/projects/ with raw_trace.jsonl
# (+ time.txt), db.duckdb deleted, no results/ and no archive/.
#
# Fixed settings: --mode vanilla, --run_id 0, Claude Code's default bash timeout
# (no --bash-default-timeout-ms). Auth: claude = Claude Code account; codex reads
# OPENAI_API_KEY from .env.

set -uo pipefail
cd "$(dirname "$(readlink -f "$0")")"

TASK_NAME="correlated_pairs"
RUN_ID=2
RUN_PY="tasks/${TASK_NAME}/run.py"

# Each entry: "<agent> <model> <prompt> <sf>"
EXPS=(
  "claude claude-opus-4-7 cmpr_eff 100"
)

declare -a FAILED=()

for e in "${EXPS[@]}"; do
  read -r agent model prompt sf <<< "$e"
  tag="agent=${agent} model=${model} sf=${sf} vanilla-prompt=${prompt}"
  echo ""
  echo "======================================================================"
  echo ">>> $(date '+%F %T')  ${tag}"
  echo "======================================================================"
  python3 "$RUN_PY" \
    --agent "$agent" \
    --mode vanilla \
    --vanilla-prompt "$prompt" \
    --sf "$sf" \
    --model "$model" \
    --run_id "$RUN_ID"
  rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "!!! FAILED (exit $rc): ${tag}"
    FAILED+=("${tag} (exit $rc)")
  fi
done

echo ""
echo "======================================================================"
if [ "${#FAILED[@]}" -eq 0 ]; then
  echo "All remaining runs completed."
else
  echo "${#FAILED[@]} run(s) FAILED:"
  printf '  - %s\n' "${FAILED[@]}"
fi
echo "======================================================================"
