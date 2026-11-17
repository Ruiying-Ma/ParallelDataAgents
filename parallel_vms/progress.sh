#!/usr/bin/env bash
#
# Show per-VM matrix progress: how many configs have started/finished/failed,
# what each VM is working on right now, and whether the matrix process is alive.
# Reads each VM's ~/ParallelAgents/run_matrix_<task>.log over SSH.
#
set -uo pipefail
export PATH=/snap/bin:/usr/bin:/bin:$PATH

PROJECT=ruiyingm-260511
ZONE=us-central1-a

# vm : task
MAP=(
  "parallel-worker-1-correlated-pairs:gender_spending_pattern"
  "parallel-worker-2-fd-hard:fd_hard"
  "parallel-worker-3-gender-spending-pattern-3:gender_spending_pattern_3"
  "parallel-worker-4-habitual-returner-discovery:habitual_returner_discovery"
  "parallel-worker-5-trend-diagnosis:trend_diagnosis"
  "parallel-worker-6-view-reverse-engineering:view_reverse_engineering"
)

for entry in "${MAP[@]}"; do
  vm="${entry%%:*}"; task="${entry##*:}"
  echo "==== $task  ($vm) ===="
  timeout 60 gcloud compute ssh "$vm" --project="$PROJECT" --zone="$ZONE" --quiet --command="
    trials=~/ParallelAgents/tasks/${task}/trials
    # Pick the most recently written matrix log, whether or not it is
    # prompt-namespaced (run_matrix_<task>.log OR run_matrix_<task>_<prompt>.log).
    log=\$(ls -t ~/ParallelAgents/run_matrix_${task}*.log 2>/dev/null | head -1)
    if [ -n \"\$log\" ] && [ -f \"\$log\" ]; then
      echo \"  log     : \$(basename \"\$log\")\"
      echo \"  started : \$(grep -ac '>>> RUN' \"\$log\") configs\"
      echo \"  skipped : \$(grep -ac '>>> SKIP' \"\$log\") configs\"
      echo \"  failed  : \$(grep -ac '!!! FAILED' \"\$log\") configs\"
      echo \"  now on  : \$(grep -a '>>> RUN' \"\$log\" | tail -1 | sed 's/^>>> //')\"
    else
      echo \"  (no matrix log yet)\"
    fi
    echo \"  trials on disk: \$(ls \"\$trials\" 2>/dev/null | wc -l)\"
    echo \"  matrix alive : \$(ps aux | grep -c '[w]orker_matrix.sh') process(es)\"
  " 2>&1 | grep -vE "zonal-dns|global DNS|reduce the risk|Learn more|WARNING: Some requests|known hosts|Updating project|propagate" \
    || echo "  (SSH timed out — VM likely busy with a heavy sf100 run; try again)"
done