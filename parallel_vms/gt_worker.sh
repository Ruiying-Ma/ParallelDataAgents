#!/usr/bin/env bash
# Start a worker, measure GT on small + large + full sf100, stop.
set -uo pipefail
PROJECT=ruiyingm-260511; ZONE=us-central1-a
PYBIN=/home/ruiying021120/miniconda3/envs/paragent/bin/python3
VM="${1:?usage: gt_worker.sh <vm>}"
HERE="$(dirname "$(readlink -f "$0")")"; REPO="$(readlink -f "$HERE/..")"
CACHE='$HOME/db_cache/trend_diagnosis/sf100'
sc(){ gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="$1"; }
echo "[$VM] start"; gcloud compute instances start "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
n=0; until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command='true' >/dev/null 2>&1; do n=$((n+1)); [ "$n" -ge 40 ] && { echo "[$VM] ssh-timeout"; exit 1; }; sleep 15; done
echo "[$VM] sync trend/metric/scorer"
sc "mkdir -p \$HOME/td_score /tmp/duck_spill" >/dev/null 2>&1
for f in tasks/trend_diagnosis/trend.sql tasks/trend_diagnosis/metric.sql; do
  gcloud compute scp "$REPO/$f" "$VM:/home/ruiying021120/td_score/$(basename "$f")" --project="$PROJECT" --zone="$ZONE" --quiet
done
gcloud compute scp "$REPO/parallel_vms/gt_score.py" "$VM:/home/ruiying021120/td_score/gt_score.py" --project="$PROJECT" --zone="$ZONE" --quiet
echo "[$VM] measure GT (small, large, FULL sf100)"
sc "TREND_DIR=\$HOME/td_score $PYBIN \$HOME/td_score/gt_score.py \
   small $CACHE/db.sample.duckdb__r0.001_min1000_max50000 \
   large $CACHE/db.sample.large.duckdb__r0.01_min10000_max500000 \
   full-sf100 $CACHE/db.duckdb"
echo "[$VM] stop"; gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "[$VM] done"
