#!/usr/bin/env bash
#
# Extra gender_spending_pattern runs — claude (claude-opus-4-7), sf100.
# Four runs, each a NEW (mode/prompt, run_id) not already present:
#
#   1. vanilla cmpr                       run_id=1
#   2. vanilla cmpr_budg, time-limit 1h   run_id=2   (run0=1h already exists; this is a fresh slot)
#   3. vanilla cmpr_budg, time-limit 30m  run_id=3   (run1=30m already exists; this is a fresh slot)
#   4. duckloop (mat_perm/para/topk)      run_id=1   (same axes as trial ..._duckloop_sf100_..._260630_000713)
#
# run_id choice: cmpr_budg's run_name does NOT encode the time-limit, so run0
# (=1h) and run1 (=30m) are already taken; using run_id 2 and 3 keeps the two
# new cmpr_budg runs distinct and non-overwriting.
#
# Bash timeout (--bash-default-timeout-ms): ALL FOUR runs (vanilla + duckloop) pass 30000, so
#   they are aligned. ⚠ Note this flag is CURRENTLY INERT for real (non-interactive) runs:
#   tasks/runner.py only writes it into .claude/settings.json on the --interactive path; the
#   real path delegates to run_claude.py, which is not passed the flag and builds its own
#   --settings (no BASH_*_TIMEOUT_MS). So at runtime EVERY run uses Claude Code's built-in
#   default (120000 / 2 min) — vanilla and duckloop alike. Passing 30000 keeps them aligned and
#   makes the 30s take effect IF the runner is later fixed to forward it.
#
# Outputs (runner delegates to run_claude.py): tasks/gender_spending_pattern/trials/<project>/
# (raw_trace.jsonl + time.txt + deliverables) and traces/<run_name>.jsonl.

set -uo pipefail

# Repo root = directory of this script.
cd "$(dirname "$(readlink -f "$0")")"

# ── knobs ───────────────────────────────────────────────────────────────────--
RUN_PY="tasks/gender_spending_pattern/run.py"
MODEL="claude-opus-4-7"
SF=100
VANILLA_BASH_TIMEOUT_MS=30000   # 30s flag (inert at runtime -> 120s); passed for consistency
DUCKLOOP_BASH_TIMEOUT_MS=30000  # same flag on duckloop, to align with the vanilla runs

declare -a FAILED=()

run() {  # description, then the run.py args
  local desc="$1"; shift
  echo ""
  echo "========================================================================"
  echo ">>> $(date '+%F %T')  ${desc}"
  echo "========================================================================"
  python3 "$RUN_PY" "$@"
  local rc=$?
  [ "$rc" -ne 0 ] && FAILED+=("${desc} (exit $rc)")
}

# # 1. vanilla cmpr, run_id=1
# run "cmpr  sf${SF}  run_id=1" \
#   --agent claude --mode vanilla --vanilla-prompt cmpr \
#   --sf "$SF" --model "$MODEL" --run_id 1 \
#   --bash-default-timeout-ms "$VANILLA_BASH_TIMEOUT_MS"

# 2. vanilla cmpr_budg, time-limit 1 hour, run_id=2
run "cmpr_budg(1h)  sf${SF}  run_id=2" \
  --agent claude --mode vanilla --vanilla-prompt cmpr_budg --time-limit "1 hour" \
  --sf "$SF" --model "$MODEL" --run_id 3 \
  --bash-default-timeout-ms "$VANILLA_BASH_TIMEOUT_MS"

# # 3. vanilla cmpr_budg, time-limit 30 minutes, run_id=3
# run "cmpr_budg(30m)  sf${SF}  run_id=3" \
#   --agent claude --mode vanilla --vanilla-prompt cmpr_budg --time-limit "30 minutes" \
#   --sf "$SF" --model "$MODEL" --run_id 3 \
#   --bash-default-timeout-ms "$VANILLA_BASH_TIMEOUT_MS"

# # 4. duckloop (mat_perm / para / topk), run_id=1  — same axes as trial ..._000713
# duckloop_args=(
#   --agent claude --mode duckloop
#   --sf "$SF" --model "$MODEL" --run_id 1
#   --materialize perm_table --parallel batched --trim topk
# )
# [ -n "$DUCKLOOP_BASH_TIMEOUT_MS" ] && duckloop_args+=(--bash-default-timeout-ms "$DUCKLOOP_BASH_TIMEOUT_MS")
# run "duckloop(mat_perm/para/topk)  sf${SF}  run_id=1" "${duckloop_args[@]}"

# ── summary ──────────────────────────────────────────────────────────────────--
echo ""
echo "========================================================================"
if [ "${#FAILED[@]}" -eq 0 ]; then
  echo "All 4 runs completed."
else
  echo "${#FAILED[@]} run(s) FAILED:"
  printf '  - %s\n' "${FAILED[@]}"
fi
echo "========================================================================"
