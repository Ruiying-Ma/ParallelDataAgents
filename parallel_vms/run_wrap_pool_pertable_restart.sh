#!/usr/bin/env bash
#
# Control-side restart driver for the `wrap_pool_pertable` duckloop variant on ONE
# worker VM. Same shape as run_wrap_pool_restart.sh (reboot before every trial;
# one trial per boot; poll the bucket) but VARIANT=wrap_pool_pertable and sync_code
# additionally ships the wrap_pool_pertable overlay (__init__/_pertable/_stddev) +
# the updated runner.py / _db_cache.py (variant registration + pertable staging).
# sf100-only (the pertable100k/1m samples exist only at sf100).
#
# Usage:
#   MATRIX_SFS=100 MATRIX_RUN_IDS=0 PROMPT=cmpr_budg MODEL=gpt-5.6-sol \
#     USE_OPENAI=1 TIME_LIMIT="1 hour" \
#     bash parallel_vms/run_wrap_pool_pertable_restart.sh <vm> <task>
#
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
BUCKET=gs://ruiyingm-260511-parallel-exp
PROMPT="${PROMPT:-cmpr_budg}"
VARIANT="${VARIANT:-wrap_pool_pertable}"
MODEL="${MODEL:-gpt-5.6-sol}"
REMOTE=/home/ruiying021120/ParallelAgents
MAX_WAIT_ITERS=600

VM="${1:?usage: run_wrap_pool_pertable_restart.sh <vm> <task>}"
TASK="${2:?usage: run_wrap_pool_pertable_restart.sh <vm> <task>}"
HERE="$(dirname "$(readlink -f "$0")")"
REPO="$(readlink -f "$HERE/..")"

if [ -n "${MATRIX_SFS:-}" ];     then read -ra SFS     <<< "$MATRIX_SFS";     else SFS=(100); fi
if [ -n "${MATRIX_RUN_IDS:-}" ]; then read -ra RUN_IDS <<< "$MATRIX_RUN_IDS"; else RUN_IDS=(0); fi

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

sync_code() {
  local f
  # 1. repo-tree files (runner + cache + entry points + parser).
  for f in \
    .env \
    run_codex.py \
    run_claude.py \
    parse_trace.py \
    tasks/runner.py \
    tasks/_sample_db_common.py \
    tasks/_db_cache.py \
    duckloop/__init__.py \
    duckloop/_render.py \
    duckloop/_util.py \
    duckloop/_log.py \
    duckloop_readmes/wrap_small.md \
    duckloop_readmes/wrap_large.md \
    duckloop_readmes/wrap_pool_small.md \
    duckloop_readmes/wrap_pool_large.md \
    duckloop_readmes/wrap_pool_large_noprefix.md; do
    if [ -f "$REPO/$f" ]; then
      gcloud compute scp "$REPO/$f" "$VM:$REMOTE/$f" --project="$PROJECT" --zone="$ZONE" --quiet
    fi
  done
  # 1b. per-task files (run.py + prompt + templates; best-effort).
  gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet \
    --command="mkdir -p $REMOTE/tasks/$TASK"
  for f in run.py _sample_db.py "task_vanilla_${PROMPT}.md" metrics_template.sql duckloop_hint.md \
           fd_determinant_template.sql \
           ground_truth.sql ground_truth_metrics.sql metric.sql modify_db.sql; do
    if [ -f "$REPO/tasks/$TASK/$f" ]; then
      gcloud compute scp "$REPO/tasks/$TASK/$f" "$VM:$REMOTE/tasks/$TASK/$f" \
        --project="$PROJECT" --zone="$ZONE" --quiet
    fi
  done
  # 2. wrap base package + wrap_pool overlay + wrap_pool_pertable overlay (the
  #    runner assembles wrap -> wrap_pool overlay -> wrap_pool_pertable overlay).
  gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet \
    --command="mkdir -p $REMOTE/duckloop_variants/loop_sample_db/wrap $REMOTE/duckloop_variants/loop_sample_db/wrap_pool $REMOTE/duckloop_variants/loop_sample_db/wrap_pool_pertable"
  for f in __init__.py _chunker.py _loop.py _materialize.py _plan_cost.py _render.py _sample.py sitecustomize.py; do
    gcloud compute scp \
      "$REPO/duckloop_variants/loop_sample_db/wrap/$f" \
      "$VM:$REMOTE/duckloop_variants/loop_sample_db/wrap/$f" \
      --project="$PROJECT" --zone="$ZONE" --quiet
  done
  for f in __init__.py _loop.py _render.py _sample.py _stddev.py; do
    gcloud compute scp \
      "$REPO/duckloop_variants/loop_sample_db/wrap_pool/$f" \
      "$VM:$REMOTE/duckloop_variants/loop_sample_db/wrap_pool/$f" \
      --project="$PROJECT" --zone="$ZONE" --quiet
  done
  for f in __init__.py _pertable.py _stddev.py; do
    gcloud compute scp \
      "$REPO/duckloop_variants/loop_sample_db/wrap_pool_pertable/$f" \
      "$VM:$REMOTE/duckloop_variants/loop_sample_db/wrap_pool_pertable/$f" \
      --project="$PROJECT" --zone="$ZONE" --quiet
  done
  # 1c. pertable has no README of its own: runner.py falls back to
  #     wrap_pool_{small,large}.md. Remove any stale pertable README on the worker
  #     so it can't silently take precedence over that fallback.
  gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet \
    --command="rm -f $REMOTE/duckloop_readmes/wrap_pool_pertable_small.md $REMOTE/duckloop_readmes/wrap_pool_pertable_large.md"
  # 2b. the cost_estimate package (a subdirectory of wrap/): pertable's loop
  #     estimate imports it and runner.py copies it into the assembled package.
  #     Replace it wholesale so no stale module survives.
  gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet \
    --command="rm -rf $REMOTE/duckloop_variants/loop_sample_db/wrap/cost_estimate"
  gcloud compute scp --recurse \
    "$REPO/duckloop_variants/loop_sample_db/wrap/cost_estimate" \
    "$VM:$REMOTE/duckloop_variants/loop_sample_db/wrap/" \
    --project="$PROJECT" --zone="$ZONE" --quiet
  # 3. the worker-side trial script (into home, not the repo tree).
  gcloud compute scp "$HERE/worker_wrap_pool_pertable_trial.sh" \
    "$VM:/home/ruiying021120/worker_wrap_pool_pertable_trial.sh" \
    --project="$PROJECT" --zone="$ZONE" --quiet
}

echo "===== wrap_pool_pertable restart-driver  vm=$VM task=$TASK  start $(date -u +%FT%TZ) ====="
echo "plan: sf {${SFS[*]}} x run_id {${RUN_IDS[*]}}  prompt=$PROMPT variant=$VARIANT model=$MODEL (reboot before every trial)"

for sf in "${SFS[@]}"; do
  for run_id in "${RUN_IDS[@]}"; do
    echo ""
    echo ">>> $(date -u +%FT%TZ)  TRIAL task=$TASK sf=$sf run_id=$run_id variant=$VARIANT"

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

    if [ -n "${USE_OPENAI:-}" ]; then
      echo "    forcing OpenAI provider (commenting ARENA_API_KEY in worker .env)"
      gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet \
        --command="sed -i 's/^ARENA_API_KEY=/#ARENA_API_KEY=/' /home/ruiying021120/ParallelAgents/.env"
    fi

    echo "    launching trial (detached): SF=$sf RUN_ID=$run_id PROMPT=$PROMPT MODEL=$MODEL"
    gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="\
      TASK='$TASK' SF='$sf' RUN_ID='$run_id' PROMPT='$PROMPT' CODEX_MODEL='$MODEL' \
      VARIANT='$VARIANT' CODEX_SANDBOX='${CODEX_SANDBOX:-}' \
      TIME_LIMIT='${TIME_LIMIT:-}' \
      nohup bash /home/ruiying021120/worker_wrap_pool_pertable_trial.sh \
        > /home/ruiying021120/trial_wrap_pool_pertable_sf${sf}_run${run_id}.log 2>&1 < /dev/null & \
      echo launched pid=\$!"

    echo "    waiting for trial upload (polling bucket every 3 min)..."
    n=0
    until run_done "$sf" "$run_id"; do
      n=$((n+1))
      if [ "$n" -ge "$MAX_WAIT_ITERS" ]; then echo "    TIMEOUT waiting for sf$sf run$run_id"; break; fi
      sleep 180
    done
    if run_done "$sf" "$run_id"; then echo "    ✓ DONE sf$sf run$run_id"; fi
  done
done

echo ""
echo "===== wrap_pool_pertable driver finished vm=$VM task=$TASK  $(date -u +%FT%TZ) ====="
