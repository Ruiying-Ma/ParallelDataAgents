#!/usr/bin/env bash
#
# Build 4 replicate SMALL samples for ONE OR MORE tasks on ONE worker VM,
# SEQUENTIALLY (never two tasks at once — avoids the memory/IO crash), then stop.
# Starts the VM once, and for each task in order: verify full DB, sync sampler
# modules + driver, run make_var_samples.py (4 reps, generated in sequence),
# poll to completion, print the listing. Stops the VM at the very end.
#
# Usage:  bash parallel_vms/make_var_samples_multi.sh <vm-name> <task> [<task> ...]
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
REMOTE=/home/ruiying021120/ParallelAgents
PYBIN=/home/ruiying021120/miniconda3/envs/paragent/bin/python3
VM="${1:?usage: make_var_samples_multi.sh <vm> <task> [task ...]}"; shift
TASKS=("$@")
[ "${#TASKS[@]}" -ge 1 ] || { echo "no tasks given"; exit 1; }
REPS="${REPS:-4}"
# Optional custom seeds for the (deterministic) habitual sampler, e.g.
# HAB_SEEDS=10,12,14,16 to make habitual reps differ from other workers'.
HAB_ARG=""; [ -n "${HAB_SEEDS:-}" ] && HAB_ARG="--hab-seeds ${HAB_SEEDS}"
HERE="$(dirname "$(readlink -f "$0")")"
REPO="$(readlink -f "$HERE/..")"

ssh_cmd() { gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="$1"; }

task_files() {  # echo the per-task sampler dependency file list
  case "$1" in
    fd_hard)                     echo "tasks/fd_hard/_sample_db.py" ;;
    habitual_returner_discovery) echo "tasks/habitual_returner_discovery/_sample_db.py" ;;
    correlated_pairs)            echo "tasks/correlated_pairs/_sample_db.py tasks/correlated_pairs/run.py" ;;
    gender_spending_pattern)     echo "tasks/gender_spending_pattern/_sample_db.py" ;;
    gender_spending_pattern_a)   echo "tasks/gender_spending_pattern_a/_sample_db.py tasks/gender_spending_pattern/_sample_db.py" ;;
    gender_spending_pattern_b)   echo "tasks/gender_spending_pattern_b/_sample_db.py tasks/gender_spending_pattern/_sample_db.py" ;;
    gender_spending_pattern_c)   echo "tasks/gender_spending_pattern_c/_sample_db.py tasks/gender_spending_pattern/_sample_db.py" ;;
    gender_spending_pattern_d)   echo "tasks/gender_spending_pattern_d/_sample_db.py tasks/gender_spending_pattern/_sample_db.py" ;;
    *) echo "__UNKNOWN__" ;;
  esac
}

echo "[$VM] start VM  (tasks: ${TASKS[*]})"
gcloud compute instances start "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "[$VM] waiting for SSH..."
n=0
until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command='true' >/dev/null 2>&1; do
  n=$((n+1)); [ "$n" -ge 40 ] && { echo "[$VM] ABORT: SSH never came up"; exit 1; }; sleep 15
done

for TASK in "${TASKS[@]}"; do
  echo "==== [$VM/$TASK] begin ($(date -u +%FT%TZ)) ===="
  FILES="$(task_files "$TASK")"
  if [ "$FILES" = "__UNKNOWN__" ]; then echo "[$VM/$TASK] SKIP: unknown task"; continue; fi

  if ! ssh_cmd "test -f \$HOME/db_cache/$TASK/sf100/db.duckdb" 2>/dev/null; then
    echo "[$VM/$TASK] SKIP: \$HOME/db_cache/$TASK/sf100/db.duckdb missing on this VM"; continue
  fi

  echo "[$VM/$TASK] syncing sampler + driver"
  for f in tasks/_db_cache.py tasks/_sample_db_common.py $FILES parallel_vms/make_var_samples.py; do
    ssh_cmd "mkdir -p $REMOTE/$(dirname "$f")" >/dev/null 2>&1
    gcloud compute scp "$REPO/$f" "$VM:$REMOTE/$f" --project="$PROJECT" --zone="$ZONE" --quiet
  done

  echo "[$VM/$TASK] launching build (detached, $REPS reps, sequential)"
  ssh_cmd "cd $REMOTE && nohup $PYBIN parallel_vms/make_var_samples.py --task $TASK --sf 100 --reps $REPS $HAB_ARG > \$HOME/varsamp_${TASK}.log 2>&1 < /dev/null & echo launched pid=\$!"

  echo "[$VM/$TASK] polling for completion (every 60s, ~4h cap)..."
  n=0
  while true; do
    if ssh_cmd "grep -q '\[VARSAMP DONE\]' \$HOME/varsamp_${TASK}.log" 2>/dev/null; then
      echo "[$VM/$TASK] DONE"; break
    fi
    if ssh_cmd "grep -qE 'Traceback \(most recent|\[abort\]|\[cache-guard\] ABORT' \$HOME/varsamp_${TASK}.log" 2>/dev/null; then
      echo "[$VM/$TASK] ERROR:"; ssh_cmd "tail -30 \$HOME/varsamp_${TASK}.log"; break
    fi
    n=$((n+1)); [ "$n" -ge 240 ] && { echo "[$VM/$TASK] TIMEOUT (~4h)"; break; }
    sleep 60
  done

  echo "[$VM/$TASK] result:"
  ssh_cmd "tail -12 \$HOME/varsamp_${TASK}.log; echo '---'; ls -la \$HOME/db_cache/$TASK/sf100/samples_var/ 2>/dev/null | grep -E '\.rep' | grep -v sizes.json"
  echo "==== [$VM/$TASK] end ($(date -u +%FT%TZ)) ===="
done

echo "[$VM] all tasks done -> stopping VM"
gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "[$VM] finished"
