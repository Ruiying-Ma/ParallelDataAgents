#!/usr/bin/env bash
# Run the batches-vs-pool benchmark on a worker with the hr small sample.
#   bash run_on_worker.sh [worker-vm]          (default: parallel-worker-2-fd-hard)
# Starts the VM, syncs this folder + the wrap runtime, copies the cached small
# sample to db.duckdb, runs capture -> setting1 -> setting2, pulls results, stops VM.
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
VM="${1:-parallel-worker-2-fd-hard}"
REPO=/home/ruiying021120/ParallelAgents
REMOTE_DIR=/home/ruiying021120/loop_pool_bench
PY=/home/ruiying021120/miniconda3/envs/paragent/bin/python
SAMPLE=/home/ruiying021120/db_cache/habitual_returner_discovery/sf100/db.sample.duckdb__r0.001_min1000_max50000
HERE="$(dirname "$(readlink -f "$0")")"

echo "== start $VM =="
gcloud compute instances start "$VM" --project=$PROJECT --zone=$ZONE --quiet 2>&1 | tail -1
n=0; until timeout 15 gcloud compute ssh "$VM" --project=$PROJECT --zone=$ZONE --quiet --command='true' >/dev/null 2>&1; do
  n=$((n+1)); [ $n -ge 30 ] && { echo "SSH never came up"; exit 1; }; sleep 10; done

echo "== sync test folder + wrap runtime (incl. _render/_util/_log) =="
gcloud compute ssh "$VM" --project=$PROJECT --zone=$ZONE --quiet --command="mkdir -p $REMOTE_DIR/results $REMOTE_DIR/captured"
for f in common.py capture_queries.py setting1_batched.py setting2_pool.py sweep_pairs_fast.py sweep_triples.py README.md; do
  gcloud compute scp "$HERE/$f" "$VM:$REMOTE_DIR/$f" --project=$PROJECT --zone=$ZONE --quiet
done
# ensure the wrap variant overrides are current
for f in "$REPO"/duckloop_variants/loop_sample_db/wrap/*.py; do
  gcloud compute scp "$f" "$VM:$REPO/duckloop_variants/loop_sample_db/wrap/$(basename "$f")" --project=$PROJECT --zone=$ZONE --quiet
done
# ensure base duckloop/ (holds _render/_util/_log that the wrap package falls back to)
gcloud compute ssh "$VM" --project=$PROJECT --zone=$ZONE --quiet --command="mkdir -p $REPO/duckloop"
for f in "$REPO"/duckloop/*.py; do
  gcloud compute scp "$f" "$VM:$REPO/duckloop/$(basename "$f")" --project=$PROJECT --zone=$ZONE --quiet
done

echo "== set up db.duckdb (small sample copy) + run =="
gcloud compute ssh "$VM" --project=$PROJECT --zone=$ZONE --quiet --command="
  set -e
  cd $REMOTE_DIR
  cp -f '$SAMPLE' db.duckdb
  echo '--- capture ---'; $PY capture_queries.py 2>&1 | tail -20
  echo '--- setting1 (batched) ---'; $PY setting1_batched.py 2>&1 | tail -25
  echo '--- setting2 (pool) ---'; $PY setting2_pool.py 2>&1 | tail -25
"

echo "== pull results =="
mkdir -p "$HERE/results"
gcloud compute scp --recurse "$VM:$REMOTE_DIR/results" "$HERE/" --project=$PROJECT --zone=$ZONE --quiet
gcloud compute scp "$VM:$REMOTE_DIR/captured/meta.json" "$HERE/captured/meta.json" --project=$PROJECT --zone=$ZONE --quiet 2>/dev/null || true

echo "== stop $VM =="
gcloud compute instances stop "$VM" --project=$PROJECT --zone=$ZONE --quiet 2>&1 | tail -1
echo "done. see results/setting1.json, results/setting2.json, results/setting2_schedule.csv"
