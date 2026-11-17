#!/usr/bin/env bash
# Start a worker, ensure 0.001 small sample cached + remove orphan 0.003, stop.
set -uo pipefail
PROJECT=ruiyingm-260511; ZONE=us-central1-a
PYBIN=/home/ruiying021120/miniconda3/envs/paragent/bin/python3
VM="${1:?usage: ensure_small_worker.sh <vm>}"
HERE="$(dirname "$(readlink -f "$0")")"; REPO="$(readlink -f "$HERE/..")"
sc(){ gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="$1"; }
echo "[$VM] start"; gcloud compute instances start "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
n=0; until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command='true' >/dev/null 2>&1; do n=$((n+1)); [ "$n" -ge 40 ] && { echo "[$VM] ssh-timeout"; exit 1; }; sleep 15; done
echo "[$VM] sync sampler + cache code"
for f in tasks/_db_cache.py tasks/_sample_db_common.py tasks/trend_diagnosis/_sample_db.py; do
  gcloud compute scp "$REPO/$f" "$VM:/home/ruiying021120/ParallelAgents/$f" --project="$PROJECT" --zone="$ZONE" --quiet
done
sc "mkdir -p \$HOME/td_score" >/dev/null 2>&1
gcloud compute scp "$REPO/parallel_vms/ensure_small.py" "$VM:/home/ruiying021120/td_score/ensure_small.py" --project="$PROJECT" --zone="$ZONE" --quiet
echo "[$VM] run ensure_small"
sc "$PYBIN \$HOME/td_score/ensure_small.py"
echo "[$VM] stop"; gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "[$VM] done"
