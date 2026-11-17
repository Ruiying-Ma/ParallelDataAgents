#!/usr/bin/env bash
# Start a worker, score its cached sf100 small+large samples, stop it.
set -uo pipefail
PROJECT=ruiyingm-260511; ZONE=us-central1-a
PYBIN=/home/ruiying021120/miniconda3/envs/paragent/bin/python3
VM="${1:?usage: score_worker.sh <vm>}"
HERE="$(dirname "$(readlink -f "$0")")"; REPO="$(readlink -f "$HERE/..")"
ssh_cmd(){ gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="$1"; }
wait_ssh(){ local n=0; until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command='true' >/dev/null 2>&1; do n=$((n+1)); [ "$n" -ge 40 ] && return 1; sleep 15; done; }

echo "[$VM] start"; gcloud compute instances start "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "[$VM] wait ssh"; wait_ssh || { echo "[$VM] ssh timeout"; exit 1; }
echo "[$VM] sync scorer"
ssh_cmd "mkdir -p \$HOME/td_score" >/dev/null 2>&1
for f in tasks/trend_diagnosis/trend.sql tasks/trend_diagnosis/metric.sql parallel_vms/score_samples.py; do
  gcloud compute scp "$REPO/$f" "$VM:/home/ruiying021120/td_score/$(basename "$f")" --project="$PROJECT" --zone="$ZONE" --quiet
done
echo "[$VM] scoring (this runs the 18-table trend on both samples)..."
ssh_cmd "$PYBIN \$HOME/td_score/score_samples.py \$HOME/db_cache/trend_diagnosis/sf100"
echo "[$VM] stopping"; gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "[$VM] done"
