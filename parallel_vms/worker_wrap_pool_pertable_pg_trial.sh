#!/usr/bin/env bash
#
# Runs ON a worker VM. Executes exactly ONE `wrap_pool_pertable_pg` trial (the
# PostgreSQL port of wrap_pool_pertable, pgloop/) for TASK at SF, then uploads
# to GCS.
#
#   agent    : codex (gpt-5.6-sol / OpenAI)
#   prompt   : cmpr_budg                    (override via PROMPT env)
#   duckloop : wrap_pool_pertable_pg  (import psycopg -> pgloop; tiers are the
#              prebuilt PostgreSQL databases <task>_sf<sf>_{s1..s5,l1..l5,full})
#
# Required env: SF (10 or 100) and RUN_ID. TASK defaults to the VM's task-name
# metadata; set it when the worker holds another task's databases (worker-2:
# fd_hard sf10, worker-5: gender_spending_pattern sf10).
#
# PostgreSQL is manual-start on the workers and must be OFF during DuckDB
# trials (their [no-postgres] guard). This trial is the opposite: it starts
# PostgreSQL COLD (stop, drop the OS page cache, start) before the run and
# stops it again afterwards.
set -uo pipefail

USER_NAME=ruiying021120
REPO=/home/$USER_NAME/ParallelAgents

meta() {
  curl -s -H "Metadata-Flavor: Google" \
    "http://metadata.google.internal/computeMetadata/v1/instance/attributes/$1"
}
TASK="${TASK:-$(meta task-name)}"
BUCKET="$(meta results-bucket)"
HOST="$(hostname)"

export PATH=/home/$USER_NAME/miniconda3/envs/paragent/bin:/home/$USER_NAME/.local/bin:$PATH
cd "$REPO" || exit 1

CODEX_MODEL="${CODEX_MODEL:-gpt-5.6-sol}"
PROMPT="${PROMPT:-cmpr_budg}"
VARIANT="${VARIANT:-wrap_pool_pertable_pg}"
SF="${SF:?set SF=10|100}"
RUN_ID="${RUN_ID:?set RUN_ID=0|1|2}"
case "$SF" in 10|100) ;; *) echo "wrap_pool_pertable_pg supports SF=10|100 (got $SF)"; exit 2;; esac
TL_ARGS=()
[ -n "${TIME_LIMIT:-}" ] && TL_ARGS+=(--time-limit "$TIME_LIMIT")
BASH_DEFAULT_TIMEOUT_MS=30000
RUN_PY="tasks/${TASK}/run.py"

RUN_NAME="${TASK}_vanilla_${PROMPT}_duckloop_${VARIANT}_sf${SF}_${CODEX_MODEL}_run${RUN_ID}"
LOG="$REPO/run_wrap_pool_pertable_pg_${TASK}_${PROMPT}_sf${SF}_run${RUN_ID}.log"

pg_stop() {
  sudo pg_ctlcluster 16 main stop 2>/dev/null || true
  sudo systemctl stop postgresql 'postgresql@*' 2>/dev/null || true
}

# ── free disk before the run ─────────────────────────────────────────────────
rm -rf /home/$USER_NAME/paragent_projects/* 2>/dev/null || true
find "$REPO/tasks" -path '*/trials/*' -type f \
  \( -name '*.duckdb' -o -name '*.db' -o -name '*.sqlite' -o -name '*.parquet' -o -name '*.wal' -o -name '*.tmp' \) \
  -delete 2>/dev/null || true

gsutil -q cp - "$BUCKET/$TASK/STATUS" \
  <<< "WRAP_POOL_PERTABLE_PG RUNNING $RUN_NAME $HOST $(date -u +%FT%TZ)" || true

{
  echo "==== trial start $(date '+%F %T')  $RUN_NAME ===="
  echo "     sf=$SF variant=$VARIANT model=$CODEX_MODEL prompt=$PROMPT"

  # ── PostgreSQL: cold start ─────────────────────────────────────────────────
  pg_stop
  sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
  sudo pg_ctlcluster 16 main start
  for _ in $(seq 1 30); do pg_isready -h localhost -p 5432 -q && break; sleep 2; done
  if ! pg_isready -h localhost -p 5432 -q; then
    echo "[pg] ABORT: PostgreSQL did not come up"; pg_stop; exit 3
  fi
  echo "[pg] PostgreSQL up (cold: OS page cache dropped, fresh shared_buffers)"

  shopt -s nullglob
  done_trial=( "tasks/${TASK}/trials/"*"/${RUN_NAME}.jsonl" )
  shopt -u nullglob
  if [ "${#done_trial[@]}" -gt 0 ]; then
    echo ">>> SKIP (trial exists): ${done_trial[0]%/*}"
  else
    # The --sample-* flags are inert for this variant (nothing is sampled).
    python3 "$RUN_PY" \
      --agent codex --mode vanilla --vanilla-prompt "$PROMPT" \
      --duckloop "$VARIANT" \
      "${TL_ARGS[@]}" \
      --sf "$SF" --model "$CODEX_MODEL" --run_id "$RUN_ID" \
      --bash-default-timeout-ms "$BASH_DEFAULT_TIMEOUT_MS"
    echo "==== trial end $(date '+%F %T')  rc=$? ===="
  fi

  pg_stop
  echo "[pg] PostgreSQL stopped"
} > "$LOG" 2>&1

UPLOAD_EXCLUDE='.*([^/]*\.duckdb\.tmp/.*|\.(duckdb|db|sqlite|parquet|wal|tmp))$'
gsutil -m rsync -r -x "$UPLOAD_EXCLUDE" "$REPO/tasks/$TASK/trials" "$BUCKET/$TASK/trials" >>"$LOG" 2>&1 || true
gsutil -q cp "$LOG" "$BUCKET/$TASK/logs/$(basename "$LOG")" || true
gsutil -q cp - "$BUCKET/$TASK/STATUS" \
  <<< "WRAP_POOL_PERTABLE_PG DONE $RUN_NAME $HOST $(date -u +%FT%TZ)" || true
