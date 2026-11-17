#!/usr/bin/env bash
#
# rerun_perm_denied.sh
# ---------------------
# Re-run the 9 correlated_pairs experiments whose original traces hit the
# "Permission to use <tool> has been denied because Claude Code is running in
# don't ask mode" error.
#
# ROOT CAUSE (see investigation): Claude Code 2.1.181+ changed how Bash/Monitor
# commands are matched against the `Bash(python*)` / `Monitor(python*)` allow
# rules used in --python-only runs. Under --permission-mode dontAsk, multi-line
# `python -c "..."` and piped commands stopped matching and were auto-denied.
# CC 2.1.173 (now pinned, with DISABLE_AUTOUPDATER=1) does not have this bug, so
# re-running on the pinned binary should produce clean traces.
#
# Each original trial dir has been renamed with an INVALID_ prefix under
#   tasks/correlated_pairs/trials/
# so the bad runs are kept for reference but excluded from analysis. These
# re-runs create fresh trial dirs (new timestamp) and write traces to
#   traces/correlated_pairs_vanilla_<variant>_sf<sf>_<model>_run<orig_ts>.jsonl
# The --run_id is set to each original run's timestamp so a re-run is easy to
# trace back to the INVALID_ dir it replaces.
#
# NOTE on run #9 (cmpr / sf10 / 260611_140045): this trace was ALREADY on the
# good version 2.1.173, and its lone denial was a `Read` blocked by the deny
# rules (Read(~/ParallelAgents/**)) — i.e. the sandbox working as intended, NOT
# the dontAsk Bash regression. Re-running it will most likely reproduce the same
# (correct) Read-deny rather than "fix" anything. It is included here only
# because it matched the literal error string; comment it out if you don't want
# to spend the compute.
#
# Usage:
#   ./rerun_perm_denied.sh            # run all 9 sequentially
#   ./rerun_perm_denied.sh -n         # dry-run: print the commands only
#
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUN_PY="$REPO_ROOT/tasks/correlated_pairs/run.py"
MODEL="claude-opus-4-7"
AGENT="claude"

DRY_RUN=0
[ "${1:-}" = "-n" ] && DRY_RUN=1

# Pre-flight: confirm the pinned CC version, since the whole point is to re-run
# on a binary without the dontAsk matching regression.
echo "[preflight] claude version: $(claude --version 2>/dev/null || echo '??')"
echo "[preflight] expected      : 2.1.173 (pinned)"
echo

# One row per re-run:  "<vanilla-prompt> <sf> <orig-timestamp>"
RUNS=(
  # "cmpr_eff 100 260622_232400"
  # "cmpr_eff 10  260620_032006"
  # "cmpr_eff 1   260620_013707"
  # "cmpr_eff 100 260618_002430"
  # "cmpr_eff 10  260617_232234"
  # "cmpr     100 260620_040327"
  # "cmpr     10  260620_021016"
  "cmpr     1   260619_222809"
)

i=0
for row in "${RUNS[@]}"; do
  read -r VPROMPT SF ORIG_TS <<< "$row"
  i=$((i + 1))
  cmd=(python "$RUN_PY"
       --mode vanilla
       --vanilla-prompt "$VPROMPT"
       --sf "$SF"
       --model "$MODEL"
       --agent "$AGENT"
       --run_id "$ORIG_TS")
  echo "=================================================================="
  echo "[$i/9] vanilla_$VPROMPT  sf$SF  (replaces INVALID_..._$ORIG_TS)"
  echo "  ${cmd[*]}"
  if [ "$DRY_RUN" -eq 0 ]; then
    "${cmd[@]}"
  fi
done

echo
echo "[done] re-ran ${#RUNS[@]} experiments."
