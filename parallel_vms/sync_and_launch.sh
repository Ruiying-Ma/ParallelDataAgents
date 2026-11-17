#!/usr/bin/env bash
#
# Push locally-changed code to ONE worker VM, then launch a matrix run with a
# chosen vanilla prompt, DETACHED (survives disconnect).
#
# Use this when you've edited task code (e.g. tasks/runner.py) AFTER the VMs
# were cloned, and want that VM to run a new prompt/config with the new code.
#
# Usage:
#   bash parallel_vms/sync_and_launch.sh <vm-name> <prompt> [sfs] [run_ids]
#     <sfs>     : optional space-separated scale factors, e.g. "1 10" (skip sf100).
#                 Omit for the default "1 10 100".
#     <run_ids> : optional space-separated run ids, e.g. "0 1 2". Omit for default.
# Examples:
#   bash parallel_vms/sync_and_launch.sh parallel-worker-1-correlated-pairs cmpr_budg
#   # sf1/sf10 only (defer sf100), skips any already-completed run (no dupes):
#   bash parallel_vms/sync_and_launch.sh parallel-worker-2-fd-hard cmpr_eff "1 10"
#
# Only launch on an IDLE VM (STATUS = MATRIX DONE / stopped-then-started).
# Launching over a running matrix would start a second one on top of it.
#
set -euo pipefail

PROJECT=ruiyingm-260511
ZONE=us-central1-a
VM="${1:?usage: sync_and_launch.sh <vm-name> <prompt> [sfs] [run_ids]}"
PROMPT="${2:?usage: sync_and_launch.sh <vm-name> <prompt> [sfs] [run_ids]}"
SFS="${3:-}"        # empty -> worker_matrix.sh default (1 10 100)
RUN_IDS="${4:-}"    # empty -> worker_matrix.sh default (0 1 2)

HERE="$(dirname "$(readlink -f "$0")")"
REPO="$(readlink -f "$HERE/..")"
REMOTE=/home/ruiying021120/ParallelAgents

# Locally-changed files that the older clone doesn't have. Add more if needed.
SYNC_FILES=( run_codex.py tasks/runner.py )

echo ">>> $VM : syncing changed code"
for f in "${SYNC_FILES[@]}"; do
  echo "    $f"
  gcloud compute scp "$REPO/$f" "$VM:$REMOTE/$f" --project="$PROJECT" --zone="$ZONE" --quiet
done

echo ">>> $VM : syncing worker_matrix.sh"
gcloud compute scp "$HERE/worker_matrix.sh" "$VM:/home/ruiying021120/worker_matrix.sh" \
  --project="$PROJECT" --zone="$ZONE" --quiet

echo ">>> $VM : launching matrix (prompt=$PROMPT, sfs='${SFS:-default}', run_ids='${RUN_IDS:-default}', detached)"
gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="\
  MATRIX_SFS='$SFS' MATRIX_RUN_IDS='$RUN_IDS' PROMPT=$PROMPT \
  nohup bash /home/ruiying021120/worker_matrix.sh \
    > /home/ruiying021120/matrix_launch_${PROMPT}.log 2>&1 < /dev/null & \
  echo launched pid=\$! prompt=$PROMPT sfs='${SFS:-default}'"

echo ""
echo "Watch:   bash parallel_vms/status.sh   ($PROMPT line -> MATRIX RUNNING prompt=$PROMPT)"
echo "Collect: bash parallel_vms/collect.sh"
