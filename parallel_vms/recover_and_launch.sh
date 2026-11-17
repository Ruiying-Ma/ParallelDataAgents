#!/usr/bin/env bash
# LOCAL recovery. gcloud scp --recurse corrupted run.py (null bytes); reliable
# fix = ship a tarball. Per worker: clean ~/paragent_projects, drop the stray
# smoke trial, extract clean code, verify run.py compiles, then launch one
# cmpr_eff codex trial detached via worker_vanilla_trial.sh.
set -uo pipefail
PROJECT=ruiyingm-260511; ZONE=us-central1-a
REPO=/home/ruiying021120/ParallelAgents
TGZ=/tmp/cfa_sync.tgz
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
  echo ""; echo "==================== $VM (sf=$SF run$RID) ===================="

  echo ">>> ship tarball"
  g compute scp "$TGZ" "$VM:/tmp/cfa_sync.tgz" || { echo "!!! scp failed — skip"; continue; }

  echo ">>> clean paragent_projects + stray trials, extract, verify run.py"
  out="$(g compute ssh "$VM" --command="\
    R=$REPO; \
    rm -rf /home/ruiying021120/paragent_projects/* ; \
    rm -rf \$R/tasks/cust_fulfillment_analysis/trials ; \
    tar xzf /tmp/cfa_sync.tgz -C \$R ; \
    python3 -m py_compile \$R/tasks/cust_fulfillment_analysis/run.py && echo COMPILE_OK || echo COMPILE_FAIL")"
  echo "$out" | grep -vE "^Warning|Permanently added"
  echo "$out" | grep -q COMPILE_OK || { echo "!!! $VM run.py did not compile — skip"; continue; }

  echo ">>> launch trial detached (PROMPT=cmpr_eff SF=$SF RUN_ID=$RID)"
  g compute ssh "$VM" --command="\
    PROMPT=cmpr_eff SF=$SF RUN_ID=$RID \
    nohup bash /home/ruiying021120/worker_vanilla_trial.sh \
      > /home/ruiying021120/trial_cfa_sf${SF}_run${RID}.log 2>&1 < /dev/null & \
    echo launched pid=\$!" 2>&1 | grep -vE "^Warning|Permanently added"
  echo ">>> $VM launched"
done
echo ""; echo "Recovery complete. Verify with the status loop."
