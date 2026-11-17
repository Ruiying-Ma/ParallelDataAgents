#!/usr/bin/env bash
# LOCAL orchestrator v2 (SSH-nohup, no reboot). The worker VMs have no
# startup-script metadata, so we launch the trial directly via SSH using the
# existing worker_vanilla_trial.sh (one trial + clean GCS upload of trials/).
# Re-syncs run_codex.py + worker_vanilla_trial.sh (with verify), then launches
# PROMPT=cmpr_eff SF/RUN_ID detached.
set -uo pipefail
PROJECT=ruiyingm-260511; ZONE=us-central1-a
REPO=/home/ruiying021120/ParallelAgents
HERE="$(dirname "$(readlink -f "$0")")"; ROOT="$(readlink -f "$HERE/..")"

MAP=(
  "parallel-worker-1-correlated-pairs:1:0"
  "parallel-worker-2-fd-hard:1:1"
  "parallel-worker-3-gender-spending-pattern-3:1:2"
  "parallel-worker-4-habitual-returner-discovery:10:0"
  "parallel-worker-5-trend-diagnosis:10:1"
  "parallel-worker-6-view-reverse-engineering:10:2"
)
g(){ gcloud "$@" --project="$PROJECT" --zone="$ZONE" --quiet; }

for entry in "${MAP[@]}"; do
  IFS=':' read -r VM SF RID <<< "$entry"
  echo ""; echo "==================== $VM  (sf=$SF run_id=$RID) ===================="

  echo ">>> sync run_codex.py + worker_vanilla_trial.sh (verify mtime)"
  ok=0
  for attempt in 1 2 3; do
    g compute scp "$ROOT/run_codex.py" "$VM:$REPO/run_codex.py" && \
    g compute scp "$HERE/worker_vanilla_trial.sh" "$VM:/home/ruiying021120/worker_vanilla_trial.sh" && ok=1 && break
    echo "    scp attempt $attempt failed, retrying..."; sleep 5
  done
  [ "$ok" = 1 ] || { echo "!!! $VM: scp failed 3x — skipping"; continue; }

  echo ">>> verify code present"
  g compute ssh "$VM" --command="\
    test -f $REPO/run_codex.py && test -f /home/ruiying021120/worker_vanilla_trial.sh && \
    test -f $REPO/tasks/cust_fulfillment_analysis/run.py && \
    test -f $REPO/tpcds/databases/base_sf${SF}.duckdb && echo VERIFY_OK || echo VERIFY_FAIL" \
    | grep -q VERIFY_OK || { echo "!!! $VM: verify failed — skipping"; continue; }

  echo ">>> launch trial detached (PROMPT=cmpr_eff SF=$SF RUN_ID=$RID)"
  g compute ssh "$VM" --command="\
    PROMPT=cmpr_eff SF=$SF RUN_ID=$RID \
    nohup bash /home/ruiying021120/worker_vanilla_trial.sh \
      > /home/ruiying021120/trial_cfa_sf${SF}_run${RID}.log 2>&1 < /dev/null & \
    echo launched pid=\$!"
  echo ">>> $VM launched (sf=$SF run_id=$RID)"
done
echo ""; echo "All trials launched. Results -> gs://ruiyingm-260511-parallel-exp/cust_fulfillment_analysis/trials/"
