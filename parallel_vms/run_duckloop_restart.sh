#!/usr/bin/env bash
#
# Control-side restart driver for ONE worker VM / task.
#
# Runs the 9 duckloop trials — sf {1,10,100} x run_id {0,1,2} (sf outer,
# run_id inner) — SEQUENTIALLY, rebooting the VM before EVERY trial (including
# the first), so each trial starts from a fresh boot (clears RAM / page-cache /
# /tmp). One trial per boot; after launching a trial it polls the results
# bucket until that trial's run jsonl lands, then moves on.
#
#   agent=codex(gpt-5.5)  prompt=cmpr_eff  duckloop=mat_para_sample_trim
#   sampling: min/max rows=1000/50000 (sf100) or 100000/1000000 (sf1/sf10); ratio=0.1/0.01/0.001 (sf 1/10/100)
#
# Usage:
#   bash parallel_vms/run_duckloop_restart.sh <vm> <task>
# e.g.
#   bash parallel_vms/run_duckloop_restart.sh parallel-worker-2-fd-hard fd_hard
#
# LONG-running (sf100 trials can take hours, plus a reboot each). Launch under
# tmux on the control machine:
#   tmux new -s dl-fd_hard
#   bash parallel_vms/run_duckloop_restart.sh parallel-worker-2-fd-hard fd_hard
#   (Ctrl-b d to detach; tmux attach -t dl-fd_hard to return)
#
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
BUCKET=gs://ruiyingm-260511-parallel-exp
PROMPT="${PROMPT:-cmpr_eff}"
VARIANT=mat_para_sample_trim
MODEL="${MODEL:-gpt-5.5}"
REMOTE=/home/ruiying021120/ParallelAgents
MAX_WAIT_ITERS=600      # 600 * 180s = 30h cap per trial (safety)

VM="${1:?usage: run_duckloop_restart.sh <vm> <task>}"
TASK="${2:?usage: run_duckloop_restart.sh <vm> <task>}"
HERE="$(dirname "$(readlink -f "$0")")"
REPO="$(readlink -f "$HERE/..")"

# sf / run_id matrix — overridable via env for a restricted run, e.g.
#   MATRIX_SFS=1 MATRIX_RUN_IDS=0 PROMPT=cmpr_budg bash run_duckloop_restart.sh <vm> <task>
if [ -n "${MATRIX_SFS:-}" ];     then read -ra SFS     <<< "$MATRIX_SFS";     else SFS=(1 10 100); fi
if [ -n "${MATRIX_RUN_IDS:-}" ]; then read -ra RUN_IDS <<< "$MATRIX_RUN_IDS"; else RUN_IDS=(0 1 2); fi

ratio_for() { case "$1" in 1) echo 0.1;; 10) echo 0.01;; 100) echo 0.001;; *) echo "?";; esac; }

run_done() {  # $1=sf $2=run_id -> 0 if the trial's run jsonl is already in the bucket.
              # The jsonl is nested one level under trials/ (inside the trial
              # folder), so the glob needs BOTH a folder wildcard and a file
              # wildcard — a single '*' does NOT cross '/' in gsutil.
  gsutil -q ls \
    "$BUCKET/$TASK/trials/"*"_vanilla_${PROMPT}_duckloop_${VARIANT}_sf${1}_${MODEL}_"*"/"*"_vanilla_${PROMPT}_duckloop_${VARIANT}_sf${1}_${MODEL}_run${2}.jsonl" \
    >/dev/null 2>&1
}

wait_ssh() {  # block until VM accepts ssh (after a restart / at start)
  local n=0
  until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command='true' >/dev/null 2>&1; do
    n=$((n+1)); [ "$n" -ge 40 ] && return 1; sleep 15
  done
}

sync_code() {  # ship everything the mat_para_sample_trim run reads that a fresh
               # worker lacks or has stale. Updated 260714 for the per-task
               # sample_db refactor: the sample builder is no longer bundled in
               # duckloop/ — it is tasks/_sample_db_common.py (shared engine) +
               # tasks/<task>/_sample_db.py (per-task builder), dispatched by
               # tasks/runner.py. The old duckloop _sample_db.py is gone.
  local f
  # 1. repo-tree files that differ from / are newer than the worker's checkout
  for f in \
    run_codex.py \
    run_claude.py \
    parse_trace.py \
    tasks/runner.py \
    tasks/_sample_db_common.py \
    duckloop/__init__.py \
    duckloop_readmes/mat_para_sample_trim.md; do
    gcloud compute scp "$REPO/$f" "$VM:$REMOTE/$f" --project="$PROJECT" --zone="$ZONE" --quiet
  done
  # 1b. per-task files: run.py + the harness-only per-task sample builder, plus
  #     (best-effort) the chosen prompt's task.md and the metrics template.
  gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet \
    --command="mkdir -p $REMOTE/tasks/$TASK"
  for f in run.py _sample_db.py "task_vanilla_${PROMPT}.md" metrics_template.sql duckloop_hint.md \
           pattern_template.sql habitual_returner_label.sql fd_determinant_template.sql; do
    if [ -f "$REPO/tasks/$TASK/$f" ]; then
      gcloud compute scp "$REPO/tasks/$TASK/$f" "$VM:$REMOTE/tasks/$TASK/$f" \
        --project="$PROJECT" --zone="$ZONE" --quiet
    fi
  done
  # 2. the standalone variant package (untracked in git, so a fresh worker lacks
  #    it). NOTE: _sample_db.py is intentionally NOT shipped anymore; remove any
  #    stale copy so the old builder can't shadow the new dispatch.
  gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet \
    --command="mkdir -p $REMOTE/duckloop_variants/loop_sample_db/mat_para_sample_trim; \
      rm -f $REMOTE/duckloop_variants/loop_sample_db/mat_para_sample_trim/_sample_db.py \
            $REMOTE/tasks/duckloop_sample_repair.py"
  for f in _chunker.py _loop.py _materialize.py _sample.py; do
    gcloud compute scp \
      "$REPO/duckloop_variants/loop_sample_db/mat_para_sample_trim/$f" \
      "$VM:$REMOTE/duckloop_variants/loop_sample_db/mat_para_sample_trim/$f" \
      --project="$PROJECT" --zone="$ZONE" --quiet
  done
  # 3. the worker-side trial script (into home, not the repo tree)
  gcloud compute scp "$HERE/worker_duckloop_trial.sh" \
    "$VM:/home/ruiying021120/worker_duckloop_trial.sh" \
    --project="$PROJECT" --zone="$ZONE" --quiet
}

echo "===== duckloop restart-driver  vm=$VM task=$TASK  start $(date -u +%FT%TZ) ====="
echo "plan: sf {${SFS[*]}} x run_id {${RUN_IDS[*]}}  (reboot before every trial)"

for sf in "${SFS[@]}"; do
  for run_id in "${RUN_IDS[@]}"; do
    echo ""
    echo ">>> $(date -u +%FT%TZ)  TRIAL task=$TASK sf=$sf run_id=$run_id ratio=$(ratio_for "$sf")"

    if run_done "$sf" "$run_id"; then
      echo "    already in bucket — skipping"; continue
    fi

    echo "    reboot: stop -> start (fresh boot)"
    gcloud compute instances stop  "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
    gcloud compute instances start "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null

    echo "    waiting for SSH..."
    if ! wait_ssh; then echo "    ABORT: SSH never came up"; exit 1; fi

    echo "    syncing code + worker script"
    sync_code

    echo "    launching trial (detached): SF=$sf RUN_ID=$run_id PROMPT=$PROMPT" \
         "min_rows=${SAMPLE_MIN_ROWS:-default} max_rows=${SAMPLE_MAX_ROWS:-default}"
    # Forward the sampling bounds when set on the driver's env (empty -> the
    # worker's own defaults via ${VAR:-...}); ratio stays per-sf in the worker.
    gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="\
      TASK='$TASK' SF='$sf' RUN_ID='$run_id' PROMPT='$PROMPT' CODEX_MODEL='$MODEL' \
      SAMPLE_MIN_ROWS='${SAMPLE_MIN_ROWS:-}' SAMPLE_MAX_ROWS='${SAMPLE_MAX_ROWS:-}' \
      SAMPLE_RATIO='${SAMPLE_RATIO:-}' CODEX_SANDBOX='${CODEX_SANDBOX:-}' \
      nohup bash /home/ruiying021120/worker_duckloop_trial.sh \
        > /home/ruiying021120/trial_sf${sf}_run${run_id}.log 2>&1 < /dev/null & \
      echo launched pid=\$!"

    echo "    waiting for trial upload (polling bucket every 3 min)..."
    n=0
    until run_done "$sf" "$run_id"; do
      n=$((n+1))
      if [ "$n" -ge "$MAX_WAIT_ITERS" ]; then echo "    TIMEOUT (~30h) waiting for sf$sf run$run_id"; break; fi
      sleep 180
    done
    if run_done "$sf" "$run_id"; then echo "    ✓ DONE sf$sf run$run_id"; fi
  done
done

echo ""
echo "===== driver finished vm=$VM task=$TASK  $(date -u +%FT%TZ) ====="
echo "Collect:  bash parallel_vms/collect.sh   |  then stop the VM if done."
