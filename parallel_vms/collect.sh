#!/usr/bin/env bash
#
# Download worker results from the bucket into ./parallel_results/<task>/.
# Pulls ONLY the clean per-run trial (trials/) plus run.log + STATUS.
# Deliberately SKIPS paragent_projects/ — on the cloned disks that directory
# also contains ~71 pre-existing historical runs, which are just clutter and
# duplicate the trials/ folder for this experiment.
#
# Safe to re-run; rsync only fetches what changed (e.g. rerun after fd_hard
# finishes to grab just that task).
#
set -euo pipefail
BUCKET=gs://ruiyingm-260511-parallel-exp
DEST="$(dirname "$(readlink -f "$0")")/../parallel_results"

TASKS=(
  correlated_pairs
  fd_hard
  gender_spending_pattern_3
  habitual_returner_discovery
  trend_diagnosis
  view_reverse_engineering
  gender_spending_pattern
)

# Never download large database artifacts. Trial folders normally contain only
# small text files (.sql/.jsonl/.html/.md/.txt, all well under 1 MB). Two kinds
# of big binaries can end up alongside them and must be skipped:
#   - db.duckdb (+ .wal)      : the working database copy
#   - db.duckdb.tmp/*.tmp     : DuckDB's on-disk spill dir for sf100 queries
#                               (seen at ~20 GB — this is what hung collect.sh)
#   -x takes a Python regex matched against the object path; matches are skipped.
EXCLUDE='.*([^/]*\.duckdb\.tmp/.*|\.(duckdb|db|sqlite|parquet|wal|tmp))$'

for task in "${TASKS[@]}"; do
  mkdir -p "$DEST/$task/trials"
  # the actual experiment output (one folder per run), minus any DB files
  gsutil -m rsync -r -x "$EXCLUDE" "$BUCKET/$task/trials" "$DEST/$task/trials" 2>/dev/null || true
  # small text artifacts
  gsutil -q cp "$BUCKET/$task/run.log" "$DEST/$task/run.log" 2>/dev/null || true
  gsutil -q cp "$BUCKET/$task/STATUS"  "$DEST/$task/STATUS"  2>/dev/null || true
done

echo "Results in: $DEST  (trials/ + run.log + STATUS per task; paragent_projects skipped)"
