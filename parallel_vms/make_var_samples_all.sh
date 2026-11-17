#!/usr/bin/env bash
#
# Fan out replicate-small-sample builds across the 5 assigned workers IN PARALLEL
# (trend_diagnosis skipped). Each worker builds 4 reps sequentially, then stops.
#
# NOTE: GCP VM instance names are SCRAMBLED relative to tasks. The mapping below
# pins each user-facing "worker-N" (= parallel-worker-N-*) to the task it builds;
# every VM is confirmed to hold that task's full DB via cache replication within
# its group (A={1,2,3}: fd_hard/habitual/trend ; B={4,5,6}: cp/gsp/gsp_3).
#
# Usage:  bash parallel_vms/make_var_samples_all.sh
set -uo pipefail
HERE="$(dirname "$(readlink -f "$0")")"

# "VM name : task"  (worker-3 trend_diagnosis skipped)
PAIRS=(
  "parallel-worker-1-correlated-pairs:fd_hard"                       # worker-1
  "parallel-worker-2-fd-hard:habitual_returner_discovery"            # worker-2
  "parallel-worker-4-habitual-returner-discovery:correlated_pairs"   # worker-4
  "parallel-worker-5-trend-diagnosis:gender_spending_pattern"        # worker-5
  "parallel-worker-6-view-reverse-engineering:gender_spending_pattern_3"  # worker-6
)

mkdir -p "$HOME/varsamp_logs"
pids=()
for pair in "${PAIRS[@]}"; do
  vm="${pair%%:*}"; task="${pair##*:}"
  log="$HOME/varsamp_logs/${task}.orchestrate.log"
  echo "[launch] $vm -> $task  (log: $log)"
  nohup bash "$HERE/make_var_samples_worker.sh" "$vm" "$task" > "$log" 2>&1 &
  pids+=("$!")
done

echo "[launch] ${#pids[@]} workers building in parallel; pids: ${pids[*]}"
echo "[launch] tail -f $HOME/varsamp_logs/*.orchestrate.log to watch"
wait
echo "[all] every worker orchestration finished"
