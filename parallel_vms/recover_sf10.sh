#!/usr/bin/env bash
set -uo pipefail
P=ruiyingm-260511; Z=us-central1-a; R=/home/ruiying021120/ParallelAgents
g(){ gcloud "$@" --project="$P" --zone="$Z" --quiet; }
for entry in "parallel-worker-4-habitual-returner-discovery:10:0" \
             "parallel-worker-5-trend-diagnosis:10:1" \
             "parallel-worker-6-view-reverse-engineering:10:2"; do
  IFS=':' read -r VM SF RID <<< "$entry"
  echo ""; echo "==================== $VM (sf=$SF run$RID) ===================="
  echo ">>> scp run_claude.py"
  g compute scp "$R/run_claude.py" "$VM:$R/run_claude.py" || { echo "!!! scp fail"; continue; }
  echo ">>> verify deps compile + clean paragent_projects + stray trials"
  out="$(g compute ssh "$VM" --command="\
    R=$R; \
    grep -c duckloop_paths \$R/run_claude.py; \
    python3 -m py_compile \$R/run_claude.py \$R/run_codex.py \$R/tasks/cust_fulfillment_analysis/run.py && echo COMPILE_OK || echo COMPILE_FAIL; \
    rm -rf /home/ruiying021120/paragent_projects/* ; rm -rf \$R/tasks/cust_fulfillment_analysis/trials")"
  echo "$out" | grep -vE "^Warning|Permanently added"
  echo "$out" | grep -q COMPILE_OK || { echo "!!! $VM compile failed — skip"; continue; }
  echo ">>> launch sf10 trial detached"
  g compute ssh "$VM" --command="\
    PROMPT=cmpr_eff SF=$SF RUN_ID=$RID nohup bash /home/ruiying021120/worker_vanilla_trial.sh \
      > /home/ruiying021120/trial_cfa_sf${SF}_run${RID}.log 2>&1 < /dev/null & echo launched pid=\$!" 2>&1 | grep -vE "^Warning|Permanently added"
done
echo ""; echo "sf10 recovery complete"
