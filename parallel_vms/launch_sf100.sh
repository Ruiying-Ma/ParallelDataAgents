#!/usr/bin/env bash
set -uo pipefail
P=ruiyingm-260511; Z=us-central1-a; R=/home/ruiying021120/ParallelAgents
g(){ gcloud "$@" --project="$P" --zone="$Z" --quiet; }
for entry in "parallel-worker-1-correlated-pairs:100:0" \
             "parallel-worker-2-fd-hard:100:1" \
             "parallel-worker-3-gender-spending-pattern-3:100:2"; do
  IFS=':' read -r VM SF RID <<< "$entry"
  echo ""; echo "==================== $VM (sf=$SF run$RID) ===================="
  echo ">>> set metadata (task-name, sf, run-id)"
  g compute instances add-metadata "$VM" --metadata=task-name=cust_fulfillment_analysis,sf="$SF",run-id="$RID"
  echo ">>> ship tarball"
  g compute scp /tmp/cfa_sync.tgz "$VM:/tmp/cfa_sync.tgz" || { echo "!!! scp fail"; continue; }
  echo ">>> clean paragent_projects + stray trials, extract, verify compile"
  out="$(g compute ssh "$VM" --command="\
    R=$R; rm -rf /home/ruiying021120/paragent_projects/* ; rm -rf \$R/tasks/cust_fulfillment_analysis/trials ; \
    tar xzf /tmp/cfa_sync.tgz -C \$R ; \
    python3 -m py_compile \$R/run_claude.py \$R/run_codex.py \$R/tasks/cust_fulfillment_analysis/run.py \$R/tasks/runner.py && echo COMPILE_OK || echo COMPILE_FAIL")"
  echo "$out" | grep -vE "^Warning|Permanently added"
  echo "$out" | grep -q COMPILE_OK || { echo "!!! $VM compile failed — skip"; continue; }
  echo ">>> launch sf100 trial detached"
  g compute ssh "$VM" --command="\
    PROMPT=cmpr_eff SF=$SF RUN_ID=$RID nohup bash /home/ruiying021120/worker_vanilla_trial.sh \
      > /home/ruiying021120/trial_cfa_sf${SF}_run${RID}.log 2>&1 < /dev/null & echo launched pid=\$!" 2>&1 | grep -vE "^Warning|Permanently added"
done
echo ""; echo "sf100 launch complete"
