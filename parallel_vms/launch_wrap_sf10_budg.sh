#!/usr/bin/env bash
set -uo pipefail
P=ruiyingm-260511; Z=us-central1-a; R=/home/ruiying021120/ParallelAgents
HERE="$(dirname "$(readlink -f "$0")")"
g(){ gcloud "$@" --project="$P" --zone="$Z" --quiet; }
for entry in "parallel-worker-4-habitual-returner-discovery:10:0" \
             "parallel-worker-5-trend-diagnosis:10:1" \
             "parallel-worker-6-view-reverse-engineering:10:2"; do
  IFS=':' read -r VM SF RID <<< "$entry"
  echo ""; echo "==================== $VM (wrap cmpr_budg sf=$SF run$RID) ===================="
  g compute instances add-metadata "$VM" --metadata=task-name=cust_fulfillment_analysis,sf="$SF",run-id="$RID" >/dev/null
  echo ">>> ship wrap tarball + worker_wrap_trial.sh"
  g compute scp /tmp/cfa_wrap.tgz "$VM:/tmp/cfa_wrap.tgz" || { echo "!!! scp tarball fail"; continue; }
  g compute scp "$HERE/worker_wrap_trial.sh" "$VM:/home/ruiying021120/worker_wrap_trial.sh" || { echo "!!! scp script fail"; continue; }
  echo ">>> clean paragent_projects + stray trials, extract, verify compile"
  out="$(g compute ssh "$VM" --command="\
    R=$R; rm -rf /home/ruiying021120/paragent_projects/* ; rm -rf \$R/tasks/cust_fulfillment_analysis/trials ; \
    tar xzf /tmp/cfa_wrap.tgz -C \$R ; \
    python3 -m py_compile \$R/run_claude.py \$R/run_codex.py \$R/tasks/runner.py \$R/tasks/_sample_db_common.py \
      \$R/tasks/cust_fulfillment_analysis/run.py \$R/tasks/cust_fulfillment_analysis/_sample_db.py \
      \$R/duckloop_variants/loop_sample_db/wrap/__init__.py \$R/duckloop_variants/loop_sample_db/wrap/_sample.py \
      && echo COMPILE_OK || echo COMPILE_FAIL")"
  echo "$out" | grep -vE "^Warning|Permanently added"
  echo "$out" | grep -q COMPILE_OK || { echo "!!! compile fail — skip"; continue; }
  echo ">>> launch wrap trial detached (ratio=0.01 min=1000 max=50000)"
  g compute ssh "$VM" --command="\
    PROMPT=cmpr_budg SF=$SF RUN_ID=$RID SAMPLE_RATIO=0.01 SAMPLE_MIN_ROWS=1000 SAMPLE_MAX_ROWS=50000 \
    nohup bash /home/ruiying021120/worker_wrap_trial.sh \
      > /home/ruiying021120/trial_cfa_wrap_sf${SF}_run${RID}.log 2>&1 < /dev/null & echo launched pid=\$!" 2>&1 | grep -vE "^Warning|Permanently added"
done
echo ""; echo "wrap sf10 cmpr_budg launch complete"
