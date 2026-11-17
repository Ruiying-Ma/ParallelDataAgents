#!/usr/bin/env bash
#
# Build 4 replicate SMALL samples for ONE task on ONE worker VM, then stop it.
# Starts the VM, syncs the task's sampler modules + the driver, runs
# make_var_samples.py detached, polls for completion, prints the listing, stops.
#
# Usage:  bash parallel_vms/make_var_samples_worker.sh <vm-name> <task>
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
REMOTE=/home/ruiying021120/ParallelAgents
PYBIN=/home/ruiying021120/miniconda3/envs/paragent/bin/python3
VM="${1:?usage: make_var_samples_worker.sh <vm> <task>}"
TASK="${2:?usage: make_var_samples_worker.sh <vm> <task>}"
REPS="${REPS:-4}"
SAMPLE="${SAMPLE:-small}"   # small (default) | large
# HAB_SEEDS: comma-separated seeds for habitual reps (e.g. 10,12,14,16) so a
# worker's habitual reps differ from other workers' (habitual is deterministic).
HAB_ARG=""
[ -n "${HAB_SEEDS:-}" ] && HAB_ARG="--hab-seeds $HAB_SEEDS"
HERE="$(dirname "$(readlink -f "$0")")"
REPO="$(readlink -f "$HERE/..")"
LOG="$HOME/varsamp_${TASK}_${SAMPLE}.log"   # local orchestration log (this script)

ssh_cmd() { gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="$1"; }

# Per-task sampler dependency files (relative to repo root).
case "$TASK" in
  fd_hard)                     FILES="tasks/fd_hard/_sample_db.py" ;;
  habitual_returner_discovery) FILES="tasks/habitual_returner_discovery/_sample_db.py" ;;
  correlated_pairs)            FILES="tasks/correlated_pairs/_sample_db.py tasks/correlated_pairs/run.py" ;;
  gender_spending_pattern)     FILES="tasks/gender_spending_pattern/_sample_db.py" ;;
  gender_spending_pattern_a)   FILES="tasks/gender_spending_pattern_a/_sample_db.py tasks/gender_spending_pattern/_sample_db.py" ;;
  gender_spending_pattern_b)   FILES="tasks/gender_spending_pattern_b/_sample_db.py tasks/gender_spending_pattern/_sample_db.py" ;;
  gender_spending_pattern_c)   FILES="tasks/gender_spending_pattern_c/_sample_db.py tasks/gender_spending_pattern/_sample_db.py" ;;
  gender_spending_pattern_d)   FILES="tasks/gender_spending_pattern_d/_sample_db.py tasks/gender_spending_pattern/_sample_db.py" ;;
  *) echo "[$VM] ABORT: unknown task $TASK"; exit 1 ;;
esac
FILES="tasks/_db_cache.py tasks/_sample_db_common.py $FILES parallel_vms/make_var_samples.py"

echo "[$VM/$TASK] start VM"
gcloud compute instances start "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "[$VM/$TASK] waiting for SSH..."
n=0
until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command='true' >/dev/null 2>&1; do
  n=$((n+1)); [ "$n" -ge 40 ] && { echo "[$VM/$TASK] ABORT: SSH never came up"; exit 1; }; sleep 15
done

echo "[$VM/$TASK] verify full DB cached"
if ! ssh_cmd "test -f \$HOME/db_cache/$TASK/sf100/db.duckdb" 2>/dev/null; then
  echo "[$VM/$TASK] ABORT: \$HOME/db_cache/$TASK/sf100/db.duckdb missing on this VM"
  gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
  exit 1
fi

echo "[$VM/$TASK] syncing sampler + driver"
for f in $FILES; do
  ssh_cmd "mkdir -p $REMOTE/$(dirname "$f")" >/dev/null 2>&1
  gcloud compute scp "$REPO/$f" "$VM:$REMOTE/$f" --project="$PROJECT" --zone="$ZONE" --quiet
done

echo "[$VM/$TASK] launching build (detached, $REPS reps)"
ssh_cmd "cd $REMOTE && nohup $PYBIN parallel_vms/make_var_samples.py --task $TASK --sf 100 --reps $REPS --sample $SAMPLE $HAB_ARG > \$HOME/varsamp_${TASK}_${SAMPLE}.log 2>&1 < /dev/null & echo launched pid=\$!"

echo "[$VM/$TASK] polling for completion (every 60s, ~3h cap)..."
n=0
while true; do
  if ssh_cmd "grep -q '\[VARSAMP DONE\]' \$HOME/varsamp_${TASK}_${SAMPLE}.log" 2>/dev/null; then
    echo "[$VM/$TASK] DONE"; break
  fi
  if ssh_cmd "grep -qE 'Traceback \(most recent|\[abort\]|\[cache-guard\] ABORT' \$HOME/varsamp_${TASK}_${SAMPLE}.log" 2>/dev/null; then
    echo "[$VM/$TASK] ERROR:"; ssh_cmd "tail -30 \$HOME/varsamp_${TASK}_${SAMPLE}.log"; break
  fi
  n=$((n+1)); [ "$n" -ge 180 ] && { echo "[$VM/$TASK] TIMEOUT (~3h)"; break; }
  sleep 60
done

echo "[$VM/$TASK] result:"
ssh_cmd "tail -20 \$HOME/varsamp_${TASK}_${SAMPLE}.log; echo '---'; ls -la \$HOME/db_cache/$TASK/sf100/samples_var/ 2>/dev/null"

echo "[$VM/$TASK] stopping VM"
gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "[$VM/$TASK] finished"
