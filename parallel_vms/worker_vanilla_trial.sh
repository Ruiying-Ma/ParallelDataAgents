#!/usr/bin/env bash
#
# Runs ON a worker VM. Executes exactly ONE *non-duckloop* vanilla trial (a
# single sf + run_id) for THIS VM's assigned task (read from instance metadata),
# then uploads the trial to GCS.
#
#   agent  : codex (gpt-5.5)
#   prompt : cmpr_budg                    (override via PROMPT env)
#   mode   : plain vanilla — NO --duckloop, NO sample, NO duckloop package
#
# Required env: SF (1|10|100) and RUN_ID.
#
# Non-duckloop sibling of worker_duckloop_trial.sh: same disk cleanup + upload,
# but the run.py invocation drops --duckloop / --sample-* and the RUN_NAME has
# no _duckloop_ segment (so it matches e.g.
# fd_hard_vanilla_cmpr_budg_sf100_gpt-5.5_run0).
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

# ── free disk before the run (mirror worker_duckloop_trial.sh) ────────────────
rm -rf /home/$USER_NAME/paragent_projects/* 2>/dev/null || true
find "$REPO/tasks" -path '*/trials/*' -type d -name '*.duckdb.tmp' -prune -exec rm -rf {} + 2>/dev/null || true
find "$REPO/tasks" -path '*/trials/*' -type f \
  \( -name '*.duckdb' -o -name '*.db' -o -name '*.sqlite' -o -name '*.parquet' -o -name '*.wal' -o -name '*.tmp' \) \
  -delete 2>/dev/null || true

CODEX_MODEL="${CODEX_MODEL:-gpt-5.5}"
PROMPT="${PROMPT:-cmpr_budg}"
SF="${SF:?set SF=1|10|100}"
RUN_ID="${RUN_ID:?set RUN_ID=0|1|2}"
RUN_PY="tasks/${TASK}/run.py"

# Optional user override of the cmpr_budg time budget (else run.py uses the
# per-(task, sf) default). Array-safe for values with spaces (e.g. "45 minutes").
TL_ARGS=()
[ -n "${TIME_LIMIT:-}" ] && TL_ARGS+=(--time-limit "$TIME_LIMIT")

# Plain-vanilla trial name (no _duckloop_ segment).
RUN_NAME="${TASK}_vanilla_${PROMPT}_sf${SF}_${CODEX_MODEL}_run${RUN_ID}"
LOG="$REPO/run_vanilla_${TASK}_${PROMPT}_sf${SF}_run${RUN_ID}.log"

gsutil -q cp - "$BUCKET/$TASK/STATUS" \
  <<< "VANILLA RUNNING $RUN_NAME $HOST $(date -u +%FT%TZ)" || true

{
  echo "==== trial start $(date '+%F %T')  $RUN_NAME ===="
  echo "     sf=$SF prompt=$PROMPT (non-duckloop vanilla)"

  # Skip only if THIS exact trial already archived (run-id-aware).
  shopt -s nullglob
  done_trial=( "tasks/${TASK}/trials/"*"/${RUN_NAME}.jsonl" )
  shopt -u nullglob
  if [ "${#done_trial[@]}" -gt 0 ]; then
    echo ">>> SKIP (trial exists): ${done_trial[0]%/*}"
  else
    python3 "$RUN_PY" \
      --agent codex --mode vanilla --vanilla-prompt "$PROMPT" \
      --sf "$SF" --model "$CODEX_MODEL" --run_id "$RUN_ID" \
      "${TL_ARGS[@]}"
    echo "==== trial end $(date '+%F %T')  rc=$? ===="
  fi
} > "$LOG" 2>&1

# Upload clean results + this log; exclude DuckDB working/spill artifacts.
UPLOAD_EXCLUDE='.*([^/]*\.duckdb\.tmp/.*|\.(duckdb|db|sqlite|parquet|wal|tmp))$'
gsutil -m rsync -r -x "$UPLOAD_EXCLUDE" "$REPO/tasks/$TASK/trials" "$BUCKET/$TASK/trials" >>"$LOG" 2>&1 || true
gsutil -q cp "$LOG" "$BUCKET/$TASK/logs/$(basename "$LOG")" || true
gsutil -q cp - "$BUCKET/$TASK/STATUS" \
  <<< "VANILLA DONE $RUN_NAME $HOST $(date -u +%FT%TZ)" || true
