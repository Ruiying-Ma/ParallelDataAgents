#!/usr/bin/env bash
#
# Run worker-3's (gender_spending_pattern_3) remaining sf100 runs, RESTARTING
# the VM before each run so every sf100 query starts from a fresh boot
# (clears RAM / page-cache / /tmp — mitigates the memory pressure that stalled
# earlier sf100 runs). Each run = ONE (prompt, run_id) at sf100.
#
# Runs SEQUENTIALLY: restart -> launch one run -> wait for its trial to upload
# to the bucket -> next. This is LONG (each sf100 run can take hours), so launch
# it under tmux on the control machine:
#     tmux new -s sf100
#     bash parallel_vms/run_sf100_restart.sh
#     (Ctrl-b d to detach; tmux attach -t sf100 to return)
#
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
VM=parallel-worker-3-gender-spending-pattern-3
TASK=gender_spending_pattern_3
BUCKET=gs://ruiyingm-260511-parallel-exp
HERE="$(dirname "$(readlink -f "$0")")"
REPO="$(readlink -f "$HERE/..")"
REMOTE=/home/ruiying021120/ParallelAgents

# The 5 remaining sf100 runs, in order — "prompt:run_id":
RUNS=( "cmpr_budg:0" "cmpr_budg:1" "cmpr_budg:2" "cmpr_eff:1" "cmpr_eff:2" )
MAX_WAIT_ITERS=600     # 600 * 180s = 30h cap per run (safety)

run_done() {  # $1=prompt $2=run_id -> exit 0 if the trial's run jsonl is in the bucket
  gsutil -q ls "$BUCKET/$TASK/trials/"*"_vanilla_${1}_sf100_gpt-5.5_"*"/"*"_vanilla_${1}_sf100_gpt-5.5_run${2}.jsonl" \
    >/dev/null 2>&1
}

wait_ssh() {  # block until VM accepts ssh (after a restart)
  local n=0
  until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command='true' >/dev/null 2>&1; do
    n=$((n+1)); [ "$n" -ge 40 ] && return 1; sleep 15
  done
}

echo "===== sf100 restart-driver for $VM — start $(date -u +%FT%TZ) ====="
echo "plan: ${RUNS[*]}"

for spec in "${RUNS[@]}"; do
  prompt="${spec%%:*}"; run_id="${spec#*:}"
  echo ""
  echo ">>> $(date -u +%FT%TZ)  RUN prompt=$prompt sf100 run_id=$run_id"

  if run_done "$prompt" "$run_id"; then
    echo "    already in bucket — skipping"; continue
  fi

  echo "    restart: stop -> start (fresh boot)"
  gcloud compute instances stop  "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
  gcloud compute instances start "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null

  echo "    waiting for SSH..."
  if ! wait_ssh; then echo "    ABORT: SSH never came up after restart"; exit 1; fi

  echo "    syncing run_codex.py + tasks/runner.py + worker_matrix.sh"
  for f in run_codex.py tasks/runner.py; do
    gcloud compute scp "$REPO/$f" "$VM:$REMOTE/$f" --project="$PROJECT" --zone="$ZONE" --quiet
  done
  gcloud compute scp "$HERE/worker_matrix.sh" "$VM:/home/ruiying021120/worker_matrix.sh" \
    --project="$PROJECT" --zone="$ZONE" --quiet

  echo "    launching (detached): MATRIX_SFS=100 MATRIX_RUN_IDS=$run_id PROMPT=$prompt"
  gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="\
    MATRIX_SFS='100' MATRIX_RUN_IDS='$run_id' PROMPT='$prompt' \
    nohup bash /home/ruiying021120/worker_matrix.sh \
      > /home/ruiying021120/run_${prompt}_sf100_run${run_id}.log 2>&1 < /dev/null & \
    echo launched pid=\$!"

  echo "    waiting for trial upload (polling bucket every 3 min)..."
  n=0
  until run_done "$prompt" "$run_id"; do
    n=$((n+1))
    if [ "$n" -ge "$MAX_WAIT_ITERS" ]; then echo "    TIMEOUT (~30h) waiting for $prompt run$run_id"; break; fi
    sleep 180
  done
  if run_done "$prompt" "$run_id"; then echo "    ✓ DONE prompt=$prompt sf100 run$run_id"; fi
done

echo ""
echo "===== restart-driver finished $(date -u +%FT%TZ) ====="
echo "Collect:  bash parallel_vms/collect.sh   |  then stop the VM if done."
