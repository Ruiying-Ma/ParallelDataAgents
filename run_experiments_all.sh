#!/usr/bin/env bash
#
# Experiment sweep across three tasks.
#
# Tasks:
#   correlated_pairs, gender_spending_pattern, trend_diagnosis
#
# Matrix (per task):
#   agent         : claude (model claude-opus-4-7) and codex (model gpt-5.5)
#   vanilla prompt: cmpr  and  cmpr_eff
#   scale factor  : 1, 10, 100
#
# Order: outer loop over task; within each task, loop over sf (1, then 10, then
# 100) following run_experiments.sh; within each sf, run all claude experiments
# first, then all codex experiments:
#   task=correlated_pairs:
#     sf=1 : claude/cmpr, claude/cmpr_eff, codex/cmpr, codex/cmpr_eff
#     sf=10: ...same four...
#     sf=100: ...same four...
#   task=gender_spending_pattern: ...same nine...   # 3 sf x (2 claude + 2 codex)
#   task=trend_diagnosis: ...same...
#
# Two full passes: the entire matrix below runs once at --run_id 0, then the
# whole matrix runs again at --run_id 1.
#
# Fixed settings: --mode vanilla, no --primitives, no --interactive,
# --bash-default-timeout-ms 30000 (30s). NOTE: --bash-default-timeout-ms is a
# Claude-only setting (injected into the project's .claude/settings.json env);
# codex ignores it (the runner does not forward it to run_codex.py). We still
# pass it on every invocation for a single consistent command line.
#
# Auth: claude uses your Claude Code account / ANTHROPIC_API_KEY; codex reads
# OPENAI_API_KEY (+ OPENAI_API_BASE) from ParallelAgents/.env.
#
# Outputs:
#   claude -> results/<task>/vanilla_<prompt>_sf<sf>/<model>/run_<run_id>/
#   codex  -> tasks/<task>/trials/<project>/  and  ~/paragent_projects/projects/<project>/

set -uo pipefail

# Repo root = directory of this script.
cd "$(dirname "$(readlink -f "$0")")"

# ── knobs ──────────────────────────────────────────────────────────────────────
TASKS=(correlated_pairs gender_spending_pattern)
RUN_IDS=(0 1)                        # two passes: full sweep at run_id 0, then again at run_id 1
                                     # (claude uses run_id in the results path; codex ignores it)

CLAUDE_MODEL="claude-opus-4-7"
CODEX_MODEL="gpt-5.5"

SFS=(1 10 100)
PROMPTS=(cmpr cmpr_eff)

BASH_DEFAULT_TIMEOUT_MS=30000        # 30s; claude-only (codex ignores it)

# ── runner ───────────────────────────────────────────────────────────────────--
declare -a FAILED=()

run_one() {
  local task="$1" agent="$2" model="$3" sf="$4" prompt="$5" run_id="$6"
  local run_py="tasks/${task}/run.py"
  local tag="run_id=${run_id} task=${task} agent=${agent} model=${model} sf=${sf} vanilla-prompt=${prompt}"

  # ── skip already-done experiments ───────────────────────────────────────────
  # A completed run leaves a copy under tasks/<task>/trials/ named
  #   <task>_vanilla_<prompt>_sf<sf>_<model>_<timestamp>
  # (the trials folder name carries NO run_id). Every existing trials folder is
  # a run_id=0 run, so we only skip when run_id==0 and a matching folder exists;
  # run_id=1 always runs (its trials would otherwise match the run0 prefix).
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
  echo ""
  echo "########################################################################"
  echo "### PASS run_id=${run_id}"
  echo "########################################################################"
  for task in "${TASKS[@]}"; do
    for sf in "${SFS[@]}"; do
      # all claude experiments for this sf, then all codex experiments
      for prompt in "${PROMPTS[@]}"; do
        run_one "$task" claude "$CLAUDE_MODEL" "$sf" "$prompt" "$run_id"
      done
      for prompt in "${PROMPTS[@]}"; do
        run_one "$task" codex "$CODEX_MODEL" "$sf" "$prompt" "$run_id"
      done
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
