#!/usr/bin/env bash
#
# Prime the correlated_pairs sf100 db_cache on ONE worker VM, then stop it.
# Starts the VM, syncs the sampler + cache + task code, runs the GENERAL
# prime_db_cache.py (full injected+de-identified DB + small 0.001/1k/50k and
# large 0.01/10k/500k samples), waits for DONE, stops the VM (cache persists on
# the boot disk). Set KEEP_RUNNING=1 to leave the VM up.
#
# Usage:  bash parallel_vms/prime_worker_correlated_pairs.sh <vm-name>
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
REMOTE=/home/ruiying021120/ParallelAgents
PYBIN=/home/ruiying021120/miniconda3/envs/paragent/bin/python3
TASK=correlated_pairs
SMALL="${SMALL:-0.001,1000,50000}"
LARGE="${LARGE:-0.01,10000,500000}"
VM="${1:?usage: prime_worker_correlated_pairs.sh <vm-name>}"
HERE="$(dirname "$(readlink -f "$0")")"
REPO="$(readlink -f "$HERE/..")"

ssh_cmd() { gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="$1"; }

wait_ssh() {
  local n=0
  until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command='true' >/dev/null 2>&1; do
    n=$((n+1)); [ "$n" -ge 40 ] && return 1; sleep 15
  done
}

echo "[$VM] start VM"
gcloud compute instances start "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "[$VM] waiting for SSH..."
wait_ssh || { echo "[$VM] ABORT: SSH never came up"; exit 1; }

echo "[$VM] base_sf100 present + free disk?"
if ! ssh_cmd "test -f $REMOTE/tpcds/databases/base_sf100.duckdb" 2>/dev/null; then
  echo "[$VM] ABORT: base_sf100.duckdb missing on worker"
  [ -z "${KEEP_RUNNING:-}" ] && gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
  exit 1
fi
ssh_cmd "df -h --output=avail \$HOME | tail -1 | xargs echo '    free on \$HOME:'" 2>/dev/null || true

echo "[$VM] syncing sampler + cache + task code"
for f in prime_db_cache.py \
         tasks/_db_cache.py tasks/_sample_db_common.py tasks/runner.py \
         tasks/$TASK/run.py tasks/$TASK/_sample_db.py \
         tasks/$TASK/metric.sql tasks/$TASK/ground_truth.sql; do
  ssh_cmd "mkdir -p $REMOTE/$(dirname "$f")" >/dev/null 2>&1
  gcloud compute scp "$REPO/$f" "$VM:$REMOTE/$f" --project="$PROJECT" --zone="$ZONE" --quiet
done

echo "[$VM] launching priming (detached): sf100 small=$SMALL large=$LARGE"
ssh_cmd "cd $REMOTE && nohup $PYBIN prime_db_cache.py --task $TASK --sf 100 \
  --small $SMALL --large $LARGE > \$HOME/prime_cp.log 2>&1 < /dev/null & echo launched pid=\$!"

echo "[$VM] polling for DONE (every 60s, ~3h cap)..."
n=0
while true; do
  if ssh_cmd "grep -q '\[prime\] DONE' \$HOME/prime_cp.log" 2>/dev/null; then
    echo "[$VM] DONE"; break
  fi
  if ssh_cmd "grep -q 'Traceback (most recent' \$HOME/prime_cp.log" 2>/dev/null; then
    echo "[$VM] ERROR — priming traceback:"; ssh_cmd "tail -25 \$HOME/prime_cp.log"; break
  fi
  n=$((n+1)); [ "$n" -ge 180 ] && { echo "[$VM] TIMEOUT (~3h)"; break; }
  sleep 60
done

echo "[$VM] final cache listing:"
ssh_cmd "tail -10 \$HOME/prime_cp.log; echo '---'; ls -la \$HOME/db_cache/$TASK/sf100/ 2>/dev/null"

if [ -z "${KEEP_RUNNING:-}" ]; then
  echo "[$VM] stopping VM"
  gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
fi
echo "[$VM] finished"
