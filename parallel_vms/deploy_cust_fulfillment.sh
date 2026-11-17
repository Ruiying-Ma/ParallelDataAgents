#!/usr/bin/env bash
# LOCAL orchestrator (not synced to workers). For each of the 6 existing worker
# VMs: re-point metadata to cust_fulfillment_analysis with its (sf, run-id),
# start it, sync the minimal code set, verify the base db exists, then reset
# (reboot) so startup.sh -> run_cust_fulfillment_analysis.sh runs one trial.
set -uo pipefail

PROJECT=ruiyingm-260511
ZONE=us-central1-a
REPO=/home/ruiying021120/ParallelAgents
HERE="$(dirname "$(readlink -f "$0")")"
ROOT="$(readlink -f "$HERE/..")"

# worker : sf : run-id
MAP=(
  "parallel-worker-1-correlated-pairs:1:0"
  "parallel-worker-2-fd-hard:1:1"
  "parallel-worker-3-gender-spending-pattern-3:1:2"
  "parallel-worker-4-habitual-returner-discovery:10:0"
  "parallel-worker-5-trend-diagnosis:10:1"
  "parallel-worker-6-view-reverse-engineering:10:2"
)

g(){ gcloud "$@" --project="$PROJECT" --zone="$ZONE" --quiet; }

for entry in "${MAP[@]}"; do
  IFS=':' read -r VM SF RID <<< "$entry"
  echo ""
  echo "==================== $VM  (sf=$SF run_id=$RID) ===================="

  echo ">>> [1/5] re-point metadata (task-name, sf, run-id)"
  g compute instances add-metadata "$VM" \
    --metadata=task-name=cust_fulfillment_analysis,sf="$SF",run-id="$RID"

  echo ">>> [2/5] start VM"
  g compute instances start "$VM"

  echo ">>> [3/5] wait for SSH"
  until g compute ssh "$VM" --command="true" 2>/dev/null; do
    echo "    ...ssh not ready, retrying in 10s"; sleep 10
  done

  echo ">>> [4/5] sync minimal code + verify base db"
  g compute scp --recurse "$ROOT/tasks/cust_fulfillment_analysis" "$VM:$REPO/tasks/"
  g compute scp "$ROOT/tasks/runner.py"                    "$VM:$REPO/tasks/runner.py"
  g compute scp "$ROOT/run_codex.py"                       "$VM:$REPO/run_codex.py"
  g compute scp "$ROOT/run_cust_fulfillment_analysis.sh"   "$VM:$REPO/run_cust_fulfillment_analysis.sh"
  g compute ssh "$VM" --command="ls -la $REPO/tpcds/databases/base_sf${SF}.duckdb" \
    || { echo "!!! base_sf${SF}.duckdb MISSING on $VM — skipping reboot"; continue; }

  echo ">>> [5/5] reset (reboot) -> startup.sh runs the trial"
  g compute instances reset "$VM"
  echo ">>> $VM launched (sf=$SF run_id=$RID)"
done

echo ""
echo "All workers dispatched. Watch: bash parallel_vms/status.sh   (or gsutil ls gs://ruiyingm-260511-parallel-exp/cust_fulfillment_analysis/)"
