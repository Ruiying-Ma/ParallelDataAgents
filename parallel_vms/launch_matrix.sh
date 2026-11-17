#!/usr/bin/env bash
#
# Dispatch the experiment matrix to the 6 already-deployed worker VMs.
# For each VM: copy worker_matrix.sh over, then launch it DETACHED (nohup) so
# it survives the SSH session closing. Each VM runs the matrix for its own task.
#
# Re-runnable: worker_matrix.sh skips run_id=0 configs whose trials already
# exist, so completed work is not repeated.
#
# Run from repo root:
#   bash parallel_vms/launch_matrix.sh                       # all 6 VMs
#   bash parallel_vms/launch_matrix.sh parallel-worker-4-... # only the VM(s) named
#
# Target specific VMs (e.g. to re-run only a failed one) by passing their names
# as arguments. worker_matrix.sh skips run_id=0 configs that already have
# trials, so only the missing/failed runs are executed.
#
# WARNING: do NOT relaunch a VM whose matrix is still RUNNING — it would start a
# second matrix on top of the first. Only relaunch VMs that are DONE/idle.
#
set -euo pipefail

PROJECT=ruiyingm-260511
ZONE=us-central1-a
SCRIPT="$(dirname "$(readlink -f "$0")")/worker_matrix.sh"

# Default: all 6 VMs. If names are passed as args, target only those.
if [ "$#" -gt 0 ]; then
  VMS=( "$@" )
else
  VMS=(
    parallel-worker-1-correlated-pairs
    parallel-worker-2-fd-hard
    parallel-worker-3-gender-spending-pattern-3
    parallel-worker-4-habitual-returner-discovery
    parallel-worker-5-trend-diagnosis
    parallel-worker-6-view-reverse-engineering
  )
fi

for vm in "${VMS[@]}"; do
  echo ">>> $vm : copying worker_matrix.sh"
  gcloud compute scp "$SCRIPT" "$vm:/home/ruiying021120/worker_matrix.sh" \
    --project="$PROJECT" --zone="$ZONE" --quiet

  echo ">>> $vm : launching matrix (detached)"
  gcloud compute ssh "$vm" --project="$PROJECT" --zone="$ZONE" --quiet --command="\
    nohup bash /home/ruiying021120/worker_matrix.sh > /home/ruiying021120/matrix_launch.log 2>&1 < /dev/null & \
    echo launched pid=\$!"
done

echo ""
echo "All matrices launched. Watch with:  bash parallel_vms/status.sh"
echo "  (STATUS will show 'MATRIX RUNNING' then 'MATRIX DONE failed=N')"
echo "Collect when done:                  bash parallel_vms/collect.sh"
