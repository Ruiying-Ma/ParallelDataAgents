#!/usr/bin/env bash
# Run memattach_rw_test.py on the worker sf100 small sample (labels-as-view vs
# labels-copied), same machine/sample as setting2 & wrap_pool.
#   bash labels_ab_worker.sh [worker-vm]
set -uo pipefail
PROJECT=ruiyingm-260511; ZONE=us-central1-a
VM="${1:-parallel-worker-2-fd-hard}"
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

$SSH --command="mkdir -p $REMOTE_DIR/captured"
$SCP "$HERE/memattach_rw_test.py" "$VM:$REMOTE_DIR/memattach_rw_test.py"
$SCP "$HERE/common.py"    "$VM:$REMOTE_DIR/common.py"
for f in prefix.sql parts.jsonl template.sql meta.json; do
  $SCP "$HERE/captured/$f" "$VM:$REMOTE_DIR/captured/$f"
done

echo "== run memattach_rw on sf100 small sample =="
$SSH --command="set -e; cd $REMOTE_DIR; cp -f '$SAMPLE' db.duckdb; chmod 644 db.duckdb; $PY memattach_rw_test.py 2>&1"

echo "== stop $VM =="
gcloud compute instances stop "$VM" --project=$PROJECT --zone=$ZONE --quiet 2>&1 | tail -1
