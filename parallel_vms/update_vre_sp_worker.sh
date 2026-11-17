#!/usr/bin/env bash
#
# Control-side driver: refresh the cached sales_profile (full DB + all 10 pertable
# samples) on ONE worker VM to match the current run.py VIEW_SQL, then STOP the VM.
# Starts the VM, syncs run.py (the VIEW_SQL source) + the updater, runs it detached,
# polls to completion, prints the result, stops the VM.
#
# Usage:  bash parallel_vms/update_vre_sp_worker.sh <vm-name>
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
REMOTE=/home/ruiying021120/ParallelAgents
PYBIN=/home/ruiying021120/miniconda3/envs/paragent/bin/python3
VM="${1:?usage: update_vre_sp_worker.sh <vm>}"
HERE="$(dirname "$(readlink -f "$0")")"
REPO="$(readlink -f "$HERE/..")"

ssh_cmd() { gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="$1"; }

echo "[$VM] start VM $(date -u +%FT%TZ)"
gcloud compute instances start "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null

echo "[$VM] waiting for SSH..."
n=0
until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command='true' >/dev/null 2>&1; do
  n=$((n+1)); [ "$n" -ge 40 ] && { echo "[$VM] ABORT: SSH never came up"; exit 1; }; sleep 15
done

echo "[$VM] verify cache present"
if ! ssh_cmd "test -f \$HOME/db_cache/view_reverse_engineering/sf100/db.duckdb && test -f \$HOME/db_cache/view_reverse_engineering/sf100/db.sample.pertable1m.duckdb" 2>/dev/null; then
  echo "[$VM] ABORT: sf100 cache (db.duckdb / pertable samples) missing"
  gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
  exit 1
fi

echo "[$VM] syncing run.py + updater"
for f in tasks/view_reverse_engineering/run.py parallel_vms/update_vre_sales_profile.py; do
  ssh_cmd "mkdir -p $REMOTE/$(dirname "$f")" >/dev/null 2>&1
  gcloud compute scp "$REPO/$f" "$VM:$REMOTE/$f" --project="$PROJECT" --zone="$ZONE" --quiet
done

echo "[$VM] launching update (detached)"
ssh_cmd "cd $REMOTE && nohup $PYBIN parallel_vms/update_vre_sales_profile.py > \$HOME/vre_sp_update.log 2>&1 < /dev/null & echo launched pid=\$!"

echo "[$VM] polling (every 30s, ~1h cap)..."
n=0
while true; do
  if ssh_cmd "grep -q '\[VRE-SP-UPDATE DONE\]' \$HOME/vre_sp_update.log" 2>/dev/null; then
    echo "[$VM] DONE $(date -u +%FT%TZ)"; break
  fi
  if ssh_cmd "grep -qE 'Traceback \(most recent|\[abort\]|AssertionError' \$HOME/vre_sp_update.log" 2>/dev/null; then
    echo "[$VM] ERROR:"; ssh_cmd "tail -40 \$HOME/vre_sp_update.log"; break
  fi
  n=$((n+1)); [ "$n" -ge 120 ] && { echo "[$VM] TIMEOUT (~1h)"; break; }
  sleep 30
done

echo "[$VM] result:"
ssh_cmd "tail -20 \$HOME/vre_sp_update.log"

echo "[$VM] stopping VM $(date -u +%FT%TZ)"
gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "[$VM] finished"
