#!/usr/bin/env bash
set -uo pipefail
P=ruiyingm-260511; Z=us-central1-a; R=/home/ruiying021120/ParallelAgents
g(){ gcloud "$@" --project="$P" --zone="$Z" --quiet; }
for entry in "parallel-worker-4-habitual-returner-discovery:10:0" \
             "parallel-worker-5-trend-diagnosis:10:1" \
             "parallel-worker-6-view-reverse-engineering:10:2"; do
  IFS=':' read -r VM SF RID <<< "$entry"
  echo ""; echo "==================== $VM (cmpr_budg sf=$SF run$RID) ===================="
  g compute instances add-metadata "$VM" --metadata=task-name=cust_fulfillment_analysis,sf="$SF",run-id="$RID" >/dev/null
  echo ">>> ship tarball"; g compute scp /tmp/cfa_sync.tgz "$VM:/tmp/cfa_sync.tgz" || { echo "!!! scp fail"; continue; }
  echo ">>> clean + extract + verify compile"
  out="$(g compute ssh "$VM" --command="\
    R=$R; rm -rf /home/ruiying021120/paragent_projects/* ; rm -rf \$R/tasks/cust_fulfillment_analysis/trials ; \
    tar xzf /tmp/cfa_sync.tgz -C \$R ; \
    python3 -m py_compile \$R/run_claude.py \$R/run_codex.py \$R/tasks/runner.py \$R/tasks/cust_fulfillment_analysis/run.py && echo COMPILE_OK || echo COMPILE_FAIL")"
  echo "$out" | grep -vE "^Warning|Permanently added"
  echo "$out" | grep -q COMPILE_OK || { echo "!!! compile fail — skip"; continue; }
  echo ">>> launch cmpr_budg trial detached"
  g compute ssh "$VM" --command="\
    PROMPT=cmpr_budg SF=$SF RUN_ID=$RID nohup bash /home/ruiying021120/worker_vanilla_trial.sh \
      > /home/ruiying021120/trial_cfa_budg_sf${SF}_run${RID}.log 2>&1 < /dev/null & echo launched pid=\$!" 2>&1 | grep -vE "^Warning|Permanently added"
done
echo ""; echo "sf10 cmpr_budg launch complete"
