#!/usr/bin/env bash
#
# Runs ON a worker VM. Executes exactly ONE `wrap_pool_pertable`-variant duckloop
# trial (a single sf + run_id) for THIS VM's assigned task, then uploads to GCS.
#
#   agent    : codex (gpt-5.6-sol / OpenAI)
#   prompt   : cmpr_budg                    (override via PROMPT env)
#   duckloop : wrap_pool_pertable  (transparent, backed by the prebuilt per-table
#              flat-N samples pertable100k S1..S5 / pertable1m L1..L5, or the cached
#              FK ratio samples for fd_hard / habitual_returner; any sf)
#
# Sampling flags (--sample-ratio/min/max, --sample-*-large) select the cached FK
# ratio samples (fd_hard, habitual_returner); per-table tasks IGNORE them (setup
# PLACES the cached pertable samples, no build). Required env: SF and RUN_ID.
#
# Mirrors worker_wrap_pool_trial.sh but with VARIANT=wrap_pool_pertable.
set -uo pipefail

# ── DuckDB experiments run with PostgreSQL OFF ───────────────────────────────
# Some workers also host a PostgreSQL cache (postgres_config/). Its server
# (shared_buffers=8GB) must not share the VM with a DuckDB trial, so the env
# matches the pre-Postgres trials. Postgres does not autostart (start.conf
# manual); this guard also stops it if something left it running, and aborts
# if it cannot.
if pgrep -x postgres >/dev/null 2>&1; then
  echo "[no-postgres] PostgreSQL is running -> stopping it for this DuckDB trial"
  sudo systemctl stop postgresql 'postgresql@*' 2>/dev/null || true
  sudo pg_ctlcluster 16 main stop 2>/dev/null || true
  sleep 3
fi
if pgrep -x postgres >/dev/null 2>&1; then
  echo "[no-postgres] ABORT: PostgreSQL is still running; refusing to run a DuckDB trial"
  exit 3
fi
echo "[no-postgres] OK: PostgreSQL not running"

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

# ── free disk before the run ─────────────────────────────────────────────────
rm -rf /home/$USER_NAME/paragent_projects/* 2>/dev/null || true
find "$REPO/tasks" -path '*/trials/*' -type d -name '*.duckdb.tmp' -prune -exec rm -rf {} + 2>/dev/null || true
find "$REPO/tasks" -path '*/trials/*' -type f \
  \( -name '*.duckdb' -o -name '*.db' -o -name '*.sqlite' -o -name '*.parquet' -o -name '*.wal' -o -name '*.tmp' \) \
  -delete 2>/dev/null || true

CODEX_MODEL="${CODEX_MODEL:-gpt-5.6-sol}"
PROMPT="${PROMPT:-cmpr_budg}"
VARIANT="${VARIANT:-wrap_pool_pertable}"
SF="${SF:?set SF}"
RUN_ID="${RUN_ID:?set RUN_ID=0|1|2}"
# Placeholder sampling params (ignored by pertable setup; forwarded for parity).
SAMPLE_MIN_ROWS="${SAMPLE_MIN_ROWS:-1000}"
SAMPLE_MAX_ROWS="${SAMPLE_MAX_ROWS:-50000}"
SAMPLE_RATIO="${SAMPLE_RATIO:-0.001}"
LARGE_ARGS=()
[ -n "${SAMPLE_LARGE_RATIO:-}" ]    && LARGE_ARGS+=(--sample-ratio-large "$SAMPLE_LARGE_RATIO")
[ -n "${SAMPLE_LARGE_MIN_ROWS:-}" ] && LARGE_ARGS+=(--sample-min-rows-large "$SAMPLE_LARGE_MIN_ROWS")
[ -n "${SAMPLE_LARGE_MAX_ROWS:-}" ] && LARGE_ARGS+=(--sample-max-rows-large "$SAMPLE_LARGE_MAX_ROWS")
TL_ARGS=()
[ -n "${TIME_LIMIT:-}" ] && TL_ARGS+=(--time-limit "$TIME_LIMIT")
BASH_DEFAULT_TIMEOUT_MS=30000
RUN_PY="tasks/${TASK}/run.py"

RUN_NAME="${TASK}_vanilla_${PROMPT}_duckloop_${VARIANT}_sf${SF}_${CODEX_MODEL}_run${RUN_ID}"
# per-variant log name (the default variant keeps the old run_wrap_pool_pertable_* name)
LOG="$REPO/run_${VARIANT}_${TASK}_${PROMPT}_sf${SF}_run${RUN_ID}.log"

gsutil -q cp - "$BUCKET/$TASK/STATUS" \
  <<< "WRAP_POOL_PERTABLE RUNNING $RUN_NAME $HOST $(date -u +%FT%TZ)" || true

{
  echo "==== trial start $(date '+%F %T')  $RUN_NAME ===="
  echo "     sf=$SF variant=$VARIANT model=$CODEX_MODEL prompt=$PROMPT"

  shopt -s nullglob
  done_trial=( "tasks/${TASK}/trials/"*"/${RUN_NAME}.jsonl" )
  shopt -u nullglob
  if [ "${#done_trial[@]}" -gt 0 ]; then
    echo ">>> SKIP (trial exists): ${done_trial[0]%/*}"
  else
    python3 "$RUN_PY" \
      --agent codex --mode vanilla --vanilla-prompt "$PROMPT" \
      --duckloop "$VARIANT" \
      --sample-min-rows "$SAMPLE_MIN_ROWS" \
      --sample-max-rows "$SAMPLE_MAX_ROWS" \
      --sample-ratio "$SAMPLE_RATIO" \
      "${LARGE_ARGS[@]}" \
      "${TL_ARGS[@]}" \
      --sf "$SF" --model "$CODEX_MODEL" --run_id "$RUN_ID" \
      --bash-default-timeout-ms "$BASH_DEFAULT_TIMEOUT_MS"
    echo "==== trial end $(date '+%F %T')  rc=$? ===="
  fi
} > "$LOG" 2>&1

UPLOAD_EXCLUDE='.*([^/]*\.duckdb\.tmp/.*|\.(duckdb|db|sqlite|parquet|wal|tmp))$'
gsutil -m rsync -r -x "$UPLOAD_EXCLUDE" "$REPO/tasks/$TASK/trials" "$BUCKET/$TASK/trials" >>"$LOG" 2>&1 || true
gsutil -q cp "$LOG" "$BUCKET/$TASK/logs/$(basename "$LOG")" || true
gsutil -q cp - "$BUCKET/$TASK/STATUS" \
  <<< "WRAP_POOL_PERTABLE DONE $RUN_NAME $HOST $(date -u +%FT%TZ)" || true
