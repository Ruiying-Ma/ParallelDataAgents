#!/usr/bin/env bash
#
# Runs ON a worker VM. Executes exactly ONE `wrap_pool`-variant duckloop trial (a
# single sf + run_id) for THIS VM's assigned task (read from instance metadata),
# then uploads the trial to GCS.
#
#   agent    : codex (gpt-5.5)
#   prompt   : cmpr_eff                    (override via PROMPT env)
#   duckloop : wrap   (transparent, sample-backed `import duckdb`; the agent runs
#              in a work/ subdir with the sample/wrapper hidden in the parent)
#   sampling : min/max rows = 1000/50000 (sf100) or 100000/1000000 (sf1/sf10)
#              --sample-ratio 0.1 / 0.01 / 0.001   (for sf 1 / 10 / 100)
#
# Required env: SF (1|10|100) and RUN_ID (0|1|2).
#
# Mirrors worker_wrap_trial.sh but with VARIANT=wrap_pool. Launched detached
# (nohup) by run_wrap_restart.sh — one invocation per fresh boot. Uploads ONLY
# trials/ (excludes DuckDB working/spill artifacts) so the bucket gets small
# text files.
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
# TASK: prefer an explicit env (forwarded by the driver) over the VM's
# instance metadata, so a driver invoked as `run_wrap_restart.sh <vm> <task>`
# runs THAT task even on a VM whose metadata task-name is stale/mislabeled.
TASK="${TASK:-$(meta task-name)}"
BUCKET="$(meta results-bucket)"
HOST="$(hostname)"

export PATH=/home/$USER_NAME/miniconda3/envs/paragent/bin:/home/$USER_NAME/.local/bin:$PATH
cd "$REPO" || exit 1

# Uploads must use the VM's attached service account, not the stale interactive
# user credential (which fails non-interactively with ReauthUnattendedError and
# silently drops the trial upload). The compute SA has devstorage.read_write.
gcloud config set account 519859791867-compute@developer.gserviceaccount.com >/dev/null 2>&1 || true

# ── free disk before the run ─────────────────────────────────────────────────
rm -rf /home/$USER_NAME/paragent_projects/* 2>/dev/null || true
find "$REPO/tasks" -path '*/trials/*' -type d -name '*.duckdb.tmp' -prune -exec rm -rf {} + 2>/dev/null || true
find "$REPO/tasks" -path '*/trials/*' -type f \
  \( -name '*.duckdb' -o -name '*.db' -o -name '*.sqlite' -o -name '*.parquet' -o -name '*.wal' -o -name '*.tmp' \) \
  -delete 2>/dev/null || true

CODEX_MODEL="${CODEX_MODEL:-gpt-5.5}"
PROMPT="${PROMPT:-cmpr_eff}"
VARIANT="${VARIANT:-wrap_pool}"
SF="${SF:?set SF=1|10|100}"
RUN_ID="${RUN_ID:?set RUN_ID=0|1|2}"
# Small-sample size floor/cap. sf100 uses 1k/50k (regime A: the large sample is
# then the harness's 10x default = 10k/500k, matching the pre-built caches);
# sf1/sf10 keep 100k/1M. Env SAMPLE_MIN_ROWS/SAMPLE_MAX_ROWS override either way.
# (trend_diagnosis ignores these — its _sample_db.py sizes purely by the per-sf
# ratio over (item,store) entities — so their values don't matter for that task.)
if [ "$SF" = "100" ]; then
  SAMPLE_MIN_ROWS="${SAMPLE_MIN_ROWS:-1000}"
  SAMPLE_MAX_ROWS="${SAMPLE_MAX_ROWS:-50000}"
else
  SAMPLE_MIN_ROWS="${SAMPLE_MIN_ROWS:-100000}"
  SAMPLE_MAX_ROWS="${SAMPLE_MAX_ROWS:-1000000}"
fi
if [ -z "${SAMPLE_RATIO:-}" ]; then
  case "$SF" in
    1)   SAMPLE_RATIO=0.1   ;;
    10)  SAMPLE_RATIO=0.01  ;;
    100) SAMPLE_RATIO=0.001 ;;
    *)   echo "unsupported SF=$SF (want 1|10|100)"; exit 2 ;;
  esac
fi
# Optional explicit large-sample params (sf>=100 two-sample flow). If unset, the
# harness defaults the large sample to 10x the small sample.
LARGE_ARGS=()
[ -n "${SAMPLE_LARGE_RATIO:-}" ]    && LARGE_ARGS+=(--sample-ratio-large "$SAMPLE_LARGE_RATIO")
[ -n "${SAMPLE_LARGE_MIN_ROWS:-}" ] && LARGE_ARGS+=(--sample-min-rows-large "$SAMPLE_LARGE_MIN_ROWS")
[ -n "${SAMPLE_LARGE_MAX_ROWS:-}" ] && LARGE_ARGS+=(--sample-max-rows-large "$SAMPLE_LARGE_MAX_ROWS")
# Optional user override of the cmpr_budg time budget (array-safe for "45 minutes").
TL_ARGS=()
[ -n "${TIME_LIMIT:-}" ] && TL_ARGS+=(--time-limit "$TIME_LIMIT")
BASH_DEFAULT_TIMEOUT_MS=30000
RUN_PY="tasks/${TASK}/run.py"

RUN_NAME="${TASK}_vanilla_${PROMPT}_duckloop_${VARIANT}_sf${SF}_${CODEX_MODEL}_run${RUN_ID}"
LOG="$REPO/run_wrap_${TASK}_${PROMPT}_sf${SF}_run${RUN_ID}.log"

gsutil -q cp - "$BUCKET/$TASK/STATUS" \
  <<< "WRAP RUNNING $RUN_NAME $HOST $(date -u +%FT%TZ)" || true

{
  echo "==== trial start $(date '+%F %T')  $RUN_NAME ===="
  echo "     sf=$SF ratio=$SAMPLE_RATIO min_rows=$SAMPLE_MIN_ROWS max_rows=$SAMPLE_MAX_ROWS"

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

# Upload clean results + this log; exclude DuckDB working/spill artifacts.
UPLOAD_EXCLUDE='.*([^/]*\.duckdb\.tmp/.*|\.(duckdb|db|sqlite|parquet|wal|tmp))$'
gsutil -m rsync -r -x "$UPLOAD_EXCLUDE" "$REPO/tasks/$TASK/trials" "$BUCKET/$TASK/trials" >>"$LOG" 2>&1 || true
gsutil -q cp "$LOG" "$BUCKET/$TASK/logs/$(basename "$LOG")" || true
gsutil -q cp - "$BUCKET/$TASK/STATUS" \
  <<< "WRAP DONE $RUN_NAME $HOST $(date -u +%FT%TZ)" || true
