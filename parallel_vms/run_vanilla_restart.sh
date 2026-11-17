#!/usr/bin/env bash
#
# Control-side restart driver for ONE worker VM / task — NON-DUCKLOOP vanilla.
#
# Non-duckloop sibling of run_duckloop_restart.sh: reboots the VM before every
# trial (fresh boot), syncs the code a plain vanilla run needs (NO duckloop
# package / sample builder), launches worker_vanilla_trial.sh, and polls the
# bucket until the trial's run jsonl lands.
#
#   agent=codex(gpt-5.5)  prompt=cmpr_budg  (override via PROMPT env)  NO duckloop
#
# Usage (restrict via env):
#   MATRIX_SFS=100 MATRIX_RUN_IDS=3 PROMPT=cmpr_budg \
#     bash parallel_vms/run_vanilla_restart.sh <vm> <task>
#
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
BUCKET=gs://ruiyingm-260511-parallel-exp
PROMPT="${PROMPT:-cmpr_budg}"
MODEL="${MODEL:-gpt-5.5}"
REMOTE=/home/ruiying021120/ParallelAgents
MAX_WAIT_ITERS=600      # 600 * 180s = 30h cap per trial (safety)

VM="${1:?usage: run_vanilla_restart.sh <vm> <task>}"
TASK="${2:?usage: run_vanilla_restart.sh <vm> <task>}"
HERE="$(dirname "$(readlink -f "$0")")"
REPO="$(readlink -f "$HERE/..")"

if [ -n "${MATRIX_SFS:-}" ];     then read -ra SFS     <<< "$MATRIX_SFS";     else SFS=(1 10 100); fi
if [ -n "${MATRIX_RUN_IDS:-}" ]; then read -ra RUN_IDS <<< "$MATRIX_RUN_IDS"; else RUN_IDS=(0 1 2); fi

run_done() {  # $1=sf $2=run_id -> 0 if the NON-duckloop trial jsonl is in the bucket.
  gsutil -q ls \
    "$BUCKET/$TASK/trials/"*"_vanilla_${PROMPT}_sf${1}_${MODEL}_"*"/"*"_vanilla_${PROMPT}_sf${1}_${MODEL}_run${2}.jsonl" \
    >/dev/null 2>&1
}

wait_ssh() {
  local n=0
  until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command='true' >/dev/null 2>&1; do
    n=$((n+1)); [ "$n" -ge 40 ] && return 1; sleep 15
  done
}

sync_code() {  # NON-duckloop set: agent runners + trace parse + runner + the
               # task's run.py / prompt / templates. No duckloop package, no
               # sample builder (a plain vanilla run reads none of it).
  local f
  for f in \
    .env \
    run_codex.py \
    run_claude.py \
    parse_trace.py \
    tasks/runner.py \
    tasks/_db_cache.py; do
    gcloud compute scp "$REPO/$f" "$VM:$REMOTE/$f" --project="$PROJECT" --zone="$ZONE" --quiet
  done
  gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet \
    --command="mkdir -p $REMOTE/tasks/$TASK"
  for f in run.py "task_vanilla_${PROMPT}.md" fd_determinant_template.sql ground_truth.sql \
           metrics_template.sql pattern_template.sql shopping_attributes.sql habitual_returner_label.sql \
           trend.sql metric.sql modify_db.sql; do
    if [ -f "$REPO/tasks/$TASK/$f" ]; then
      gcloud compute scp "$REPO/tasks/$TASK/$f" "$VM:$REMOTE/tasks/$TASK/$f" \
        --project="$PROJECT" --zone="$ZONE" --quiet
    fi
  done
  gcloud compute scp "$HERE/worker_vanilla_trial.sh" \
    "$VM:/home/ruiying021120/worker_vanilla_trial.sh" \
    --project="$PROJECT" --zone="$ZONE" --quiet
}

echo "===== vanilla restart-driver  vm=$VM task=$TASK  start $(date -u +%FT%TZ) ====="
echo "plan: sf {${SFS[*]}} x run_id {${RUN_IDS[*]}}  prompt=$PROMPT  (NON-duckloop, reboot before every trial)"

for sf in "${SFS[@]}"; do
  for run_id in "${RUN_IDS[@]}"; do
    echo ""
    echo ">>> $(date -u +%FT%TZ)  TRIAL task=$TASK sf=$sf run_id=$run_id (vanilla $PROMPT)"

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

    echo "    launching trial (detached): SF=$sf RUN_ID=$run_id PROMPT=$PROMPT (non-duckloop)"
    gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="\
      TASK='$TASK' SF='$sf' RUN_ID='$run_id' PROMPT='$PROMPT' CODEX_MODEL='$MODEL' \
      TIME_LIMIT='${TIME_LIMIT:-}' \
      nohup bash /home/ruiying021120/worker_vanilla_trial.sh \
        > /home/ruiying021120/vtrial_sf${sf}_run${run_id}.log 2>&1 < /dev/null & \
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
