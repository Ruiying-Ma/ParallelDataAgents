#!/usr/bin/env bash
#
# Control-side restart driver for the `wrap_pool_pertable_pg` variant (the
# PostgreSQL port, pgloop/) on ONE worker VM. Same shape as
# run_wrap_pool_pertable_restart.sh (reboot before every trial; one trial per
# boot; poll the bucket), but sync_code ships pgloop/ + the harness instead of
# the DuckDB variant packages, and the VM is STOPPED once the driver finishes.
#
# The worker must already hold the task's PostgreSQL databases
# (build_pg_cache.py) and be prepared once with pg_prepare_worker.sh (which also
# records the integrity baseline the trial checks before and after the run).
#
# PG_MODE=pgloop (default) runs the pgloop variant; PG_MODE=vanilla runs plain
# vanilla on a private copy of the full database (see the worker script).
# PG_STORAGE=ssd (default) uses cluster 16/main on the pd-ssd (port 5432);
# PG_STORAGE=hdd uses cluster 16/hdd on the boot pd-standard disk (port 5433,
# parallel_vms/pg_hdd_copy_worker.sh); hdd run names carry "_hdd".
#
# Usage:
#   MATRIX_SFS="10" MATRIX_RUN_IDS="0" PROMPT=cmpr_budg MODEL=gpt-5.6-sol \
#     PG_MODE=pgloop PG_STORAGE=ssd USE_OPENAI=1 TIME_LIMIT="1 hour" \
#     CODEX_REASONING_EFFORT=high \
#     bash parallel_vms/run_wrap_pool_pertable_pg_restart.sh <vm> <task>
#
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
BUCKET=gs://ruiyingm-260511-parallel-exp
PROMPT="${PROMPT:-cmpr_budg}"
PG_MODE="${PG_MODE:-pgloop}"
case "$PG_MODE" in
  pgloop)  SEG="duckloop_wrap_pool_pertable_pg" ;;   # <task>_vanilla_<prompt>_<SEG>_sf..
  vanilla) SEG="pg" ;;
  *) echo "PG_MODE must be pgloop or vanilla"; exit 2 ;;
esac
PG_STORAGE="${PG_STORAGE:-ssd}"
case "$PG_STORAGE" in
  ssd) ;;
  hdd) SEG="${SEG}_hdd" ;;   # matches runner.py's run-name suffix
  *) echo "PG_STORAGE must be ssd or hdd"; exit 2 ;;
esac
MODEL="${MODEL:-gpt-5.6-sol}"
REMOTE=/home/ruiying021120/ParallelAgents
MAX_WAIT_ITERS=600

VM="${1:?usage: run_wrap_pool_pertable_pg_restart.sh <vm> <task>}"
TASK="${2:?usage: run_wrap_pool_pertable_pg_restart.sh <vm> <task>}"
HERE="$(dirname "$(readlink -f "$0")")"
REPO="$(readlink -f "$HERE/..")"

if [ -n "${MATRIX_SFS:-}" ];     then read -ra SFS     <<< "$MATRIX_SFS";     else SFS=(100); fi
if [ -n "${MATRIX_RUN_IDS:-}" ]; then read -ra RUN_IDS <<< "$MATRIX_RUN_IDS"; else RUN_IDS=(0); fi

ssh_vm() { gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="$1"; }
scp_vm() { gcloud compute scp "$@" --project="$PROJECT" --zone="$ZONE" --quiet; }

run_done() {  # $1=sf $2=run_id -> 0 if the trial's run jsonl is already in the bucket.
  gsutil -q ls \
    "$BUCKET/$TASK/trials/${TASK}_vanilla_${PROMPT}_${SEG}_sf${1}_${MODEL}_"*"/${TASK}_vanilla_${PROMPT}_${SEG}_sf${1}_${MODEL}_run${2}.jsonl" \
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
  # 1. harness + entry points + parser.
  for f in .env run_codex.py run_claude.py parse_trace.py tasks/runner.py tasks/_db_cache.py \
           parallel_vms/pg_integrity.py parallel_vms/trial_profiler.sh; do
    [ -f "$REPO/$f" ] && scp_vm "$REPO/$f" "$VM:$REMOTE/$f"
  done
  # 1b. per-task files (run.py + prompt + templates; best-effort).
  ssh_vm "mkdir -p $REMOTE/tasks/$TASK"
  for f in run.py "task_vanilla_${PROMPT}.md" metrics_template.sql duckloop_hint.md \
           fd_determinant_template.sql ground_truth.sql ground_truth_metrics.sql \
           metric.sql schema_map.json; do
    [ -f "$REPO/tasks/$TASK/$f" ] && scp_vm "$REPO/tasks/$TASK/$f" "$VM:$REMOTE/tasks/$TASK/$f"
  done
  # 2. the pgloop package + READMEs, replaced wholesale so no stale module survives.
  ssh_vm "rm -rf $REMOTE/pgloop && mkdir -p $REMOTE/pgloop"
  scp_vm --recurse "$REPO/pgloop/wrap_pool_pertable" "$REPO/pgloop/readmes" "$VM:$REMOTE/pgloop/"
  ssh_vm "find $REMOTE/pgloop -name __pycache__ -prune -exec rm -rf {} +"
  # 3. the worker-side trial script (into home, not the repo tree).
  scp_vm "$HERE/worker_wrap_pool_pertable_pg_trial.sh" \
    "$VM:/home/ruiying021120/worker_wrap_pool_pertable_pg_trial.sh"
}

echo "===== PostgreSQL restart-driver ($PG_MODE, $PG_STORAGE)  vm=$VM task=$TASK  start $(date -u +%FT%TZ) ====="
echo "plan: sf {${SFS[*]}} x run_id {${RUN_IDS[*]}}  prompt=$PROMPT model=$MODEL effort=${CODEX_REASONING_EFFORT:-default} (reboot before every trial)"

for sf in "${SFS[@]}"; do
  for run_id in "${RUN_IDS[@]}"; do
    echo ""
    echo ">>> $(date -u +%FT%TZ)  TRIAL task=$TASK sf=$sf run_id=$run_id mode=$PG_MODE"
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
      ssh_vm "sed -i 's/^ARENA_API_KEY=/#ARENA_API_KEY=/' $REMOTE/.env"
    fi

    echo "    launching trial (detached): SF=$sf RUN_ID=$run_id PROMPT=$PROMPT MODEL=$MODEL"
    ssh_vm "TASK='$TASK' SF='$sf' RUN_ID='$run_id' PROMPT='$PROMPT' CODEX_MODEL='$MODEL' PG_MODE='$PG_MODE' PG_STORAGE='$PG_STORAGE' \
      CODEX_SANDBOX='${CODEX_SANDBOX:-}' TIME_LIMIT='${TIME_LIMIT:-}' \
      CODEX_REASONING_EFFORT='${CODEX_REASONING_EFFORT:-}' \
      nohup bash /home/ruiying021120/worker_wrap_pool_pertable_pg_trial.sh \
        > /home/ruiying021120/trial_pg_${PG_MODE}_${PG_STORAGE}_sf${sf}_run${run_id}.log 2>&1 < /dev/null & \
      echo launched pid=\$!"

    echo "    waiting for trial upload (polling bucket every 3 min)..."
    n=0
    until run_done "$sf" "$run_id"; do
      status="$(gsutil -q cat "$BUCKET/$TASK/STATUS" 2>/dev/null)"
      if grep -q "ABORTED.* ${TASK}_vanilla_${PROMPT}_${SEG}_sf${sf}_${MODEL}_run${run_id} " <<< "$status"; then
        echo "    ABORTED on the worker (see $BUCKET/$TASK/logs/); stopping"
        gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
        exit 1
      fi
      # The worker uploads the trial BEFORE it posts DONE, so DONE without the
      # trial's run file means the run produced none (e.g. its setup failed):
      # report it and move on to the next run id instead of polling for hours.
      if grep -q "DONE.* ${TASK}_vanilla_${PROMPT}_${SEG}_sf${sf}_${MODEL}_run${run_id} " <<< "$status" \
           && ! run_done "$sf" "$run_id"; then
        echo "    ✗ FAILED sf$sf run$run_id: worker finished but uploaded no trial (see $BUCKET/$TASK/logs/)"
        break
      fi
      n=$((n+1))
      if [ "$n" -ge "$MAX_WAIT_ITERS" ]; then echo "    TIMEOUT waiting for sf$sf run$run_id"; break; fi
      sleep 180
    done
    if run_done "$sf" "$run_id"; then echo "    ✓ DONE sf$sf run$run_id"; fi
  done
done

echo ""
echo "    stopping $VM (driver finished)"
gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "===== PostgreSQL driver ($PG_MODE) finished vm=$VM task=$TASK  $(date -u +%FT%TZ) ====="
