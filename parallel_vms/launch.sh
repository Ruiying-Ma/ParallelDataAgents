#!/usr/bin/env bash
#
# Launch 6 parallel-experiment worker VMs, one per task.
#
# What it does (in order):
#   1. create a GCS bucket for results (idempotent),
#   2. capture THIS machine as a machine image (full disk: code + .env + data),
#   3. create 6 VMs from that image, each cloned from your current disk state,
#      each tagged with its task-name + results-bucket and the startup script.
#
# Each VM auto-runs its task on boot (see startup.sh) and uploads results to
# the bucket. VMs are NOT deleted afterward — clean them up manually once you
# have verified all results are present.
#
# Run this from the repo root:  bash parallel_vms/launch.sh
#
set -euo pipefail

# ── config (edit BUCKET to something globally unique if this name is taken) ───
PROJECT=ruiyingm-260511
ZONE=us-central1-a
REGION=us-central1
SRC=ruiying-instance-parallel-20260518
IMAGE=parallel-exp-img
BUCKET=gs://ruiyingm-260511-parallel-exp
STARTUP="$(dirname "$(readlink -f "$0")")/startup.sh"

TASKS=(
  correlated_pairs
  fd_hard
  gender_spending_pattern_3
  habitual_returner_discovery
  trend_diagnosis
  view_reverse_engineering
)

echo ">>> 1/3 create results bucket ($BUCKET)"
gsutil mb -p "$PROJECT" -l "$REGION" "$BUCKET" 2>/dev/null || echo "    (bucket already exists — ok)"

echo ">>> 2/3 create machine image ($IMAGE) from $SRC"
gcloud compute machine-images create "$IMAGE" \
  --source-instance="$SRC" \
  --source-instance-zone="$ZONE" \
  --project="$PROJECT"

echo ">>> 3/3 create 6 worker VMs"
i=1
for task in "${TASKS[@]}"; do
  name="parallel-worker-${i}-${task//_/-}"
  echo "    creating $name  (task=$task)"
  gcloud compute instances create "$name" \
    --project="$PROJECT" \
    --zone="$ZONE" \
    --source-machine-image="$IMAGE" \
    --scopes=storage-rw \
    --metadata=task-name="$task",results-bucket="$BUCKET" \
    --metadata-from-file=startup-script="$STARTUP"
  i=$((i+1))
done

echo ""
echo "Done. Watch progress with:   bash parallel_vms/status.sh"
echo "Download results with:       bash parallel_vms/collect.sh"
