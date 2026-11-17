#!/usr/bin/env bash
#
# Show the STATUS marker each worker VM wrote to the bucket.
#   RUNNING ...        -> task still going (or startup script still uploading)
#   DONE exit=0 ...     -> task finished successfully
#   DONE exit=<n!=0>    -> task finished with an error (check run.log)
# A task with no STATUS line yet has not reached the startup script upload.
#
set -euo pipefail
BUCKET=gs://ruiyingm-260511-parallel-exp

TASKS=(
  correlated_pairs
  fd_hard
  gender_spending_pattern_3
  habitual_returner_discovery
  trend_diagnosis
  view_reverse_engineering
  gender_spending_pattern
)

for task in "${TASKS[@]}"; do
  printf '%-32s ' "$task"
  gsutil -q cat "$BUCKET/$task/STATUS" 2>/dev/null || echo "(no status yet)"
done
