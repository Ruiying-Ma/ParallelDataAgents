#!/usr/bin/env bash
#
# Control-side driver: build the view_reverse_engineering sf100 cache on ONE
# worker VM, then STOP it. Starts the VM, syncs the builder scripts, launches
# build_vre_cache.sh detached, polls the worker log to completion, prints the
# result, stops the VM.
#
# Usage:  bash parallel_vms/build_vre_cache_worker.sh <vm-name>
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
REMOTE=/home/ruiying021120/ParallelAgents
VM="${1:?usage: build_vre_cache_worker.sh <vm>}"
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

echo "[$VM] verify base_sf100 present"
if ! ssh_cmd "test -f $REMOTE/tpcds/databases/base_sf100.duckdb" 2>/dev/null; then
  echo "[$VM] ABORT: base_sf100.duckdb missing"
  gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
  exit 1
fi

echo "[$VM] syncing builder scripts"
for f in \
  tasks/view_reverse_engineering/run.py \
  tasks/_db_cache.py \
  tasks/_sample_db_common.py \
  test_cte_sampling/common.py \
  test_cte_sampling/build_pertable_sample.py \
  parallel_vms/build_vre_full_db.py \
  parallel_vms/build_vre_cache.sh; do
  ssh_cmd "mkdir -p $REMOTE/$(dirname "$f")" >/dev/null 2>&1
  gcloud compute scp "$REPO/$f" "$VM:$REMOTE/$f" --project="$PROJECT" --zone="$ZONE" --quiet
done

echo "[$VM] launching build (detached)"
ssh_cmd "cd $REMOTE && nohup bash parallel_vms/build_vre_cache.sh > \$HOME/vre_cache_build.log 2>&1 < /dev/null & echo launched pid=\$!"

echo "[$VM] polling for completion (every 120s, ~10h cap)..."
n=0
while true; do
  if ssh_cmd "grep -q '\[VRE-CACHE DONE\]' \$HOME/vre_cache_build.log" 2>/dev/null; then
    echo "[$VM] DONE $(date -u +%FT%TZ)"; break
  fi
  if ssh_cmd "grep -qE 'Traceback \(most recent|\[abort\]|\[refuse\]' \$HOME/vre_cache_build.log" 2>/dev/null; then
    echo "[$VM] ERROR:"; ssh_cmd "tail -40 \$HOME/vre_cache_build.log"; break
  fi
  n=$((n+1)); [ "$n" -ge 300 ] && { echo "[$VM] TIMEOUT (~10h)"; break; }
  sleep 120
done

echo "[$VM] result (tail):"
ssh_cmd "tail -30 \$HOME/vre_cache_build.log"

echo "[$VM] stopping VM $(date -u +%FT%TZ)"
gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "[$VM] finished"
