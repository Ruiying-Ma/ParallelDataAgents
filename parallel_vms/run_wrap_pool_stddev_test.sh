#!/usr/bin/env bash
# Start worker-1 (holds fd_hard cache + reps), sync the updated duckloop/runner
# code, run the wrap_pool stddev test, print output, then stop the VM.
set -uo pipefail
PROJECT=ruiyingm-260511; ZONE=us-central1-a
VM=parallel-worker-1-correlated-pairs           # worker-1: holds fd_hard cache
REMOTE=/home/ruiying021120/ParallelAgents
PYBIN=/home/ruiying021120/miniconda3/envs/paragent/bin/python3
HERE="$(dirname "$(readlink -f "$0")")"; REPO="$(readlink -f "$HERE/..")"
sc(){ gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="$1"; }

echo "[$VM] start"; gcloud compute instances start "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
n=0; until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command='true' >/dev/null 2>&1; do
  n=$((n+1)); [ "$n" -ge 40 ] && { echo "ssh-timeout"; exit 1; }; sleep 15; done

echo "[$VM] sync updated code (runner, _db_cache, duckloop base + wrap + wrap_pool)"
for d in duckloop duckloop_variants/loop_sample_db/wrap duckloop_variants/loop_sample_db/wrap_pool; do
  sc "mkdir -p $REMOTE/$d" >/dev/null 2>&1
  gcloud compute scp --recurse "$REPO/$d/." "$VM:$REMOTE/$d/" --project="$PROJECT" --zone="$ZONE" --quiet
done
for f in tasks/runner.py tasks/_db_cache.py tasks/_sample_db_common.py tasks/fd_hard/_sample_db.py parallel_vms/wrap_pool_stddev_test.py; do
  sc "mkdir -p $REMOTE/$(dirname "$f")" >/dev/null 2>&1
  gcloud compute scp "$REPO/$f" "$VM:$REMOTE/$f" --project="$PROJECT" --zone="$ZONE" --quiet
done

echo "[$VM] run test"
sc "cd $REMOTE && $PYBIN parallel_vms/wrap_pool_stddev_test.py 2>&1"

echo "[$VM] stop"; gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "[$VM] done"
