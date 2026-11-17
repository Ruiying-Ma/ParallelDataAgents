#!/usr/bin/env bash
#
# Prime the trend_diagnosis sf100 db_cache on ONE worker VM, then stop it.
# Starts the VM, syncs the sampler + cache code, runs prime_td_cache.py
# (full injected DB + small 0.001 + large 0.01 samples), waits for DONE, stops.
#
# Usage:  bash parallel_vms/prime_worker.sh <vm-name>
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
REMOTE=/home/ruiying021120/ParallelAgents
PYBIN=/home/ruiying021120/miniconda3/envs/paragent/bin/python3
VM="${1:?usage: prime_worker.sh <vm-name>}"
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

echo "[$VM] base_sf100 present?"
if ! ssh_cmd "test -f $REMOTE/tpcds/databases/base_sf100.duckdb" 2>/dev/null; then
  echo "[$VM] ABORT: base_sf100.duckdb missing on worker"; gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null; exit 1
fi

echo "[$VM] syncing sampler + cache code"
for f in tasks/_db_cache.py tasks/_sample_db_common.py \
         tasks/trend_diagnosis/_sample_db.py tasks/trend_diagnosis/modify_db.sql \
         parallel_vms/prime_td_cache.py; do
  ssh_cmd "mkdir -p $REMOTE/$(dirname "$f")" >/dev/null 2>&1
  gcloud compute scp "$REPO/$f" "$VM:$REMOTE/$f" --project="$PROJECT" --zone="$ZONE" --quiet
done

# Clean stale small-sample + un-keyed sibling + temp artifacts, but KEEP the valid
# full db.duckdb AND the already-built large keyed sample (db.sample.large.duckdb__*).
# This lets us re-prime ONLY the small tier (ratio change) without rebuilding the
# ~40-min large sample. (Small keyed files — incl a stale/partial one — are removed
# so cached_sample can't falsely skip the small rebuild.)
echo "[$VM] cleaning stale small-sample artifacts (keeping full db + large sample)"
ssh_cmd "cd \$HOME/db_cache/trend_diagnosis/sf100 2>/dev/null && \
  rm -f db.sample.duckdb db.sample.duckdb.sizes.json db.sample.duckdb__* \
        db.sample.large.duckdb db.sample.large.duckdb.sizes.json && \
  rm -rf ./*.tmp; \
  rm -f \$HOME/prime_td_sf100.duckdb; true" >/dev/null 2>&1

echo "[$VM] launching priming (detached)"
ssh_cmd "cd $REMOTE && PRIME_SF=100 nohup $PYBIN parallel_vms/prime_td_cache.py > \$HOME/prime_td.log 2>&1 < /dev/null & echo launched pid=\$!"

echo "[$VM] polling for DONE (every 60s, ~3h cap)..."
n=0
while true; do
  if ssh_cmd "grep -q '\[prime\] DONE' \$HOME/prime_td.log" 2>/dev/null; then
    echo "[$VM] DONE"; break
  fi
  if ssh_cmd "grep -q 'Traceback (most recent' \$HOME/prime_td.log" 2>/dev/null; then
    echo "[$VM] ERROR — priming traceback:"; ssh_cmd "tail -25 \$HOME/prime_td.log"; break
  fi
  n=$((n+1)); [ "$n" -ge 180 ] && { echo "[$VM] TIMEOUT (~3h)"; break; }
  sleep 60
done

echo "[$VM] final cache listing:"
ssh_cmd "tail -8 \$HOME/prime_td.log; echo '---'; ls -la \$HOME/db_cache/trend_diagnosis/sf100/ 2>/dev/null"

echo "[$VM] stopping VM"
gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "[$VM] finished"
