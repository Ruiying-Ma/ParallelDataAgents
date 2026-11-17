#!/usr/bin/env bash
# Apples-to-apples: on ONE worker, ONE sf100 small sample (the one the #70
# workload was captured from), run the REAL setting2_pool.py and the PRODUCTION
# wrap_pool_small.py back-to-back and compare loop latency.
#   bash cmp_pool_worker.sh [worker-vm]      (default: parallel-worker-2-fd-hard)
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
VM="${1:-parallel-worker-2-fd-hard}"
REPO=/home/ruiying021120/ParallelAgents
REMOTE_DIR=/home/ruiying021120/loop_pool_bench
PY=/home/ruiying021120/miniconda3/envs/paragent/bin/python
SAMPLE=/home/ruiying021120/db_cache/habitual_returner_discovery/sf100/db.sample.duckdb__r0.001_min1000_max50000
HERE="$(dirname "$(readlink -f "$0")")"
SSH="gcloud compute ssh $VM --project=$PROJECT --zone=$ZONE --quiet"
SCP="gcloud compute scp --project=$PROJECT --zone=$ZONE --quiet"

echo "== start $VM =="
gcloud compute instances start "$VM" --project=$PROJECT --zone=$ZONE --quiet 2>&1 | tail -1
n=0; until timeout 15 $SSH --command='true' >/dev/null 2>&1; do
  n=$((n+1)); [ $n -ge 30 ] && { echo "SSH never came up"; exit 1; }; sleep 10; done

echo "== sync bench folder + captured workload =="
$SSH --command="mkdir -p $REMOTE_DIR/results $REMOTE_DIR/captured"
for f in common.py setting2_pool.py wrap_pool_small.py capture_queries.py README.md; do
  $SCP "$HERE/$f" "$VM:$REMOTE_DIR/$f"
done
# ship the EXACT captured #70 workload (do not re-capture, so both settings run
# byte-identical prefix + parts)
for f in prefix.sql parts.jsonl template.sql meta.json; do
  $SCP "$HERE/captured/$f" "$VM:$REMOTE_DIR/captured/$f"
done

echo "== sync wrap runtime: wrap/ + wrap_pool/ + base duckloop/ =="
$SSH --command="mkdir -p $REPO/duckloop_variants/loop_sample_db/wrap $REPO/duckloop_variants/loop_sample_db/wrap_pool $REPO/duckloop"
for f in "$REPO"/duckloop_variants/loop_sample_db/wrap/*.py; do
  $SCP "$f" "$VM:$REPO/duckloop_variants/loop_sample_db/wrap/$(basename "$f")"
done
for f in "$REPO"/duckloop_variants/loop_sample_db/wrap_pool/*.py; do
  $SCP "$f" "$VM:$REPO/duckloop_variants/loop_sample_db/wrap_pool/$(basename "$f")"
done
for f in "$REPO"/duckloop/*.py; do
  $SCP "$f" "$VM:$REPO/duckloop/$(basename "$f")"
done

echo "== run BOTH on the same db.duckdb (sf100 small sample) =="
$SSH --command="
  set -e
  cd $REMOTE_DIR
  cp -f '$SAMPLE' db.duckdb
  echo '======== setting2_pool.py (real) ========'
  $PY setting2_pool.py 2>&1 | tail -12
  echo
  echo '======== wrap_pool_small.py (production) ========'
  $PY wrap_pool_small.py 2>&1 | tail -40
"

echo "== pull results =="
mkdir -p "$HERE/results"
$SCP "$VM:$REMOTE_DIR/results/setting2.json"  "$HERE/results/setting2.json"  2>/dev/null || true
$SCP "$VM:$REMOTE_DIR/results/wrap_pool.json" "$HERE/results/wrap_pool.json" 2>/dev/null || true

echo "== stop $VM =="
gcloud compute instances stop "$VM" --project=$PROJECT --zone=$ZONE --quiet 2>&1 | tail -1
echo "done. compare results/setting2.json vs results/wrap_pool.json"
