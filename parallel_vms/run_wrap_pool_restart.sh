#!/usr/bin/env bash
#
# Control-side restart driver for the `wrap_pool` duckloop variant on ONE worker VM.
#
# Same shape as run_duckloop_restart.sh (reboot before EVERY trial for a fresh
# boot; one trial per boot; poll the results bucket), but VARIANT=wrap and
# sync_code ships the wrap package + sitecustomize + wrap.md + the updated
# runner/run_codex/run_claude (work/-layout logic).
#
#   agent=codex(gpt-5.5)  duckloop=wrap
#
# Usage:
#   bash parallel_vms/run_wrap_restart.sh <vm> <task>
# Restrict the matrix / prompt via env, e.g. a single sf10 run_id=0 trial:
#   MATRIX_SFS=10 MATRIX_RUN_IDS=0 PROMPT=cmpr_budg \
#     bash parallel_vms/run_wrap_restart.sh parallel-worker-2-fd-hard fd_hard
#
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
BUCKET=gs://ruiyingm-260511-parallel-exp
PROMPT="${PROMPT:-cmpr_eff}"
VARIANT="${VARIANT:-wrap_pool}"
MODEL="${MODEL:-gpt-5.5}"
REMOTE=/home/ruiying021120/ParallelAgents
MAX_WAIT_ITERS=600      # 600 * 180s = 30h cap per trial (safety)

VM="${1:?usage: run_wrap_restart.sh <vm> <task>}"
TASK="${2:?usage: run_wrap_restart.sh <vm> <task>}"
HERE="$(dirname "$(readlink -f "$0")")"
REPO="$(readlink -f "$HERE/..")"

if [ -n "${MATRIX_SFS:-}" ];     then read -ra SFS     <<< "$MATRIX_SFS";     else SFS=(1 10 100); fi
if [ -n "${MATRIX_RUN_IDS:-}" ]; then read -ra RUN_IDS <<< "$MATRIX_RUN_IDS"; else RUN_IDS=(0 1 2); fi

ratio_for() { case "$1" in 1) echo 0.1;; 10) echo 0.01;; 100) echo 0.001;; *) echo "?";; esac; }

run_done() {  # $1=sf $2=run_id -> 0 if the trial's run jsonl is already in the bucket.
  gsutil -q ls \
    "$BUCKET/$TASK/trials/"*"_vanilla_${PROMPT}_duckloop_${VARIANT}_sf${1}_${MODEL}_"*"/"*"_vanilla_${PROMPT}_duckloop_${VARIANT}_sf${1}_${MODEL}_run${2}.jsonl" \
    >/dev/null 2>&1
}

wait_ssh() {
  local n=0
  until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command='true' >/dev/null 2>&1; do
    n=$((n+1)); [ "$n" -ge 40 ] && return 1; sleep 15
  done
}

sync_code() {  # ship everything the wrap run reads that a fresh worker lacks or has stale.
  local f
  # 1. repo-tree files (runner + entry points + parser + shared sample engine).
  for f in \
    .env \
    run_codex.py \
    run_claude.py \
    parse_trace.py \
    tasks/runner.py \
    tasks/_sample_db_common.py \
    tasks/_db_cache.py \
    tasks/gender_spending_pattern/_sample_db.py \
    duckloop/__init__.py \
    duckloop/_render.py \
    duckloop/_util.py \
    duckloop/_log.py \
    duckloop_readmes/wrap_small.md \
    duckloop_readmes/wrap_large.md \
    duckloop_readmes/wrap_pool_large.md \
    duckloop_readmes/wrap_pool_large_noprefix.md; do
    gcloud compute scp "$REPO/$f" "$VM:$REMOTE/$f" --project="$PROJECT" --zone="$ZONE" --quiet
  done
  # 1b. per-task files: run.py + harness-only per-task sample builder + the
  #     chosen prompt's task.md + templates/hint (best-effort).
  gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet \
    --command="mkdir -p $REMOTE/tasks/$TASK"
  for f in run.py _sample_db.py "task_vanilla_${PROMPT}.md" metrics_template.sql duckloop_hint.md \
           pattern_template.sql habitual_returner_label.sql fd_determinant_template.sql \
           trend.sql metric.sql modify_db.sql; do
    if [ -f "$REPO/tasks/$TASK/$f" ]; then
      gcloud compute scp "$REPO/tasks/$TASK/$f" "$VM:$REMOTE/tasks/$TASK/$f" \
        --project="$PROJECT" --zone="$ZONE" --quiet
    fi
  done
  # 2. the wrap variant package (untracked in git; a fresh worker lacks it).
  #    wrap_pool is assembled as the full wrap package + base duckloop files, then
  #    the wrap_pool overlay (_sample/_loop/_render/__init__) is applied on top by
  #    the runner — so BOTH the wrap dir and the wrap_pool overlay must be present.
  gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet \
    --command="mkdir -p $REMOTE/duckloop_variants/loop_sample_db/wrap $REMOTE/duckloop_variants/loop_sample_db/wrap_pool"
  for f in __init__.py _chunker.py _loop.py _materialize.py _plan_cost.py _render.py _sample.py sitecustomize.py; do
    gcloud compute scp \
      "$REPO/duckloop_variants/loop_sample_db/wrap/$f" \
      "$VM:$REMOTE/duckloop_variants/loop_sample_db/wrap/$f" \
      --project="$PROJECT" --zone="$ZONE" --quiet
  done
  # 2b. the wrap_pool overlay files (incl. _sample.py + the new _stddev.py
  #     cross-sample-stddev module, which _sample.py imports and the runner now
  #     lists in _WRAP_POOL_OVERLAY).
  for f in __init__.py _loop.py _render.py _sample.py _stddev.py; do
    gcloud compute scp \
      "$REPO/duckloop_variants/loop_sample_db/wrap_pool/$f" \
      "$VM:$REMOTE/duckloop_variants/loop_sample_db/wrap_pool/$f" \
      --project="$PROJECT" --zone="$ZONE" --quiet
  done
  # 2c. the wrap_pool_pertable overlay files (equal-budget execute + reservoir
  #     loop). Needed to assemble the wrap_pool_pertable[_noprefix] variant; the
  #     runner overlays these ON TOP of the wrap_pool package. Untracked in git,
  #     so a fresh worker lacks them.
  gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet \
    --command="mkdir -p $REMOTE/duckloop_variants/loop_sample_db/wrap_pool_pertable"
  for f in __init__.py _pertable.py _stddev.py; do
    gcloud compute scp \
      "$REPO/duckloop_variants/loop_sample_db/wrap_pool_pertable/$f" \
      "$VM:$REMOTE/duckloop_variants/loop_sample_db/wrap_pool_pertable/$f" \
      --project="$PROJECT" --zone="$ZONE" --quiet
  done
  # 3. the worker-side trial script (into home, not the repo tree).
  gcloud compute scp "$HERE/worker_wrap_pool_trial.sh" \
    "$VM:/home/ruiying021120/worker_wrap_pool_trial.sh" \
    --project="$PROJECT" --zone="$ZONE" --quiet
}

echo "===== wrap restart-driver  vm=$VM task=$TASK  start $(date -u +%FT%TZ) ====="
echo "plan: sf {${SFS[*]}} x run_id {${RUN_IDS[*]}}  prompt=$PROMPT variant=$VARIANT (reboot before every trial)"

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

    # USE_OPENAI=1 forces the OpenAI provider: run_codex._resolve_provider prefers
    # Arena whenever ARENA_API_KEY is present, so comment it out in the worker's
    # .env (done here, before the detached launch, so there is no race).
    if [ -n "${USE_OPENAI:-}" ]; then
      echo "    forcing OpenAI provider (commenting ARENA_API_KEY in worker .env)"
      gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet \
        --command="sed -i 's/^ARENA_API_KEY=/#ARENA_API_KEY=/' /home/ruiying021120/ParallelAgents/.env"
    fi

    echo "    launching trial (detached): SF=$sf RUN_ID=$run_id PROMPT=$PROMPT" \
         "min_rows=${SAMPLE_MIN_ROWS:-default} max_rows=${SAMPLE_MAX_ROWS:-default}"
    gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="\
      TASK='$TASK' SF='$sf' RUN_ID='$run_id' PROMPT='$PROMPT' CODEX_MODEL='$MODEL' \
      VARIANT='$VARIANT' \
      SAMPLE_MIN_ROWS='${SAMPLE_MIN_ROWS:-}' SAMPLE_MAX_ROWS='${SAMPLE_MAX_ROWS:-}' \
      SAMPLE_RATIO='${SAMPLE_RATIO:-}' CODEX_SANDBOX='${CODEX_SANDBOX:-}' \
      SAMPLE_LARGE_RATIO='${SAMPLE_LARGE_RATIO:-}' \
      SAMPLE_LARGE_MIN_ROWS='${SAMPLE_LARGE_MIN_ROWS:-}' \
      SAMPLE_LARGE_MAX_ROWS='${SAMPLE_LARGE_MAX_ROWS:-}' \
      DUCKLOOP_SAMPLE_RATIO_PCT='${DUCKLOOP_SAMPLE_RATIO_PCT:-}' \
      TIME_LIMIT='${TIME_LIMIT:-}' \
      nohup bash /home/ruiying021120/worker_wrap_pool_trial.sh \
        > /home/ruiying021120/trial_wrap_sf${sf}_run${run_id}.log 2>&1 < /dev/null & \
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
echo "===== wrap driver finished vm=$VM task=$TASK  $(date -u +%FT%TZ) ====="
echo "Collect:  bash parallel_vms/collect.sh   |  then stop the VM if done."
