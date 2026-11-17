#!/usr/bin/env bash
#
# Run Claude Code on the gender_spending_pattern task with duckloop, using the
# SAME duckloop setting as the sf1 trial
# (gender_spending_pattern_duckloop_sf1_claude-opus-4-7_...) — i.e.
#   mat_perm : --materialize perm_table   (materialize the shared input ONCE as
#                                           a *permanent* table, reused per query)
#   para     : --parallel    batched      (batch the whole sweep -> parallel)
#   trim     : --trim         topk         (rank + keep top_k; supersedes --sample)
#
# These three axes select task_duckloop_mat_perm_para_topk.md as the project's
# task.md (resolved by _resolve_duckloop_prompt in tasks/gender_spending_pattern/run.py;
# any other axis combination is currently unsupported and will error).
#
# This script COMPUTES sf100 (non-interactive: it actually runs Claude). The
# runner sets up the project, delegates to run_claude.py (OTLP collector + trace
# + results), and archives outputs — no manual collector setup needed.
#
# To instead just set up a folder and print the launch command (review only),
# add --interactive and drop --run_id (as was done for the sf1 review folder).
#
# Outputs:
#   tasks/gender_spending_pattern/trials/<project>/   (raw_trace.jsonl + time.txt + deliverables)
#   ~/paragent_projects/projects/<project>/           (db.duckdb deleted after run)
#   traces/<run_name>.jsonl                           (OTLP)

set -uo pipefail

# Repo root = directory of this script.
cd "$(dirname "$(readlink -f "$0")")"

# ── knobs ───────────────────────────────────────────────────────────────────--
RUN_PY="tasks/gender_spending_pattern/run.py"
MODEL="claude-opus-4-7"     # same model as the sf1 trial
SF=100                      # this script computes sf100
RUN_ID=0                    # run id (required in non-interactive mode)
BASH_DEFAULT_TIMEOUT_MS=30000   # 30s fg->bg push threshold; matches run_experiments_all.sh (claude-only)

# ── run ─────────────────────────────────────────────────────────────────────--
echo "========================================================================"
echo ">>> $(date '+%F %T')  gender_spending_pattern duckloop (mat_perm/para/topk) sf=${SF} model=${MODEL}"
echo "========================================================================"

python3 "$RUN_PY" \
  --agent claude \
  --mode duckloop \
  --sf "$SF" \
  --model "$MODEL" \
  --materialize perm_table \
  --parallel batched \
  --trim topk \
  --run_id "$RUN_ID" \
  --bash-default-timeout-ms "$BASH_DEFAULT_TIMEOUT_MS"

rc=$?
echo ""
echo ">>> exit code: ${rc}"
exit "$rc"
