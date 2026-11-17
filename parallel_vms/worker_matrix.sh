#!/usr/bin/env bash
#
# Runs on a worker VM. Executes the full experiment matrix for THIS VM's
# assigned task (read from instance metadata), then uploads results to GCS.
#
#   agent  : codex (gpt-5.5)
#   prompt : cmpr_eff
#   matrix : sf {1,10,100}  x  run_id {0,1,2}   (9 configs)
#
# run_id=0 configs whose trials already exist are SKIPPED (so the previously
# completed sf10/run0 is not re-run). run_id 1 and 2 always run.
#
# Meant to be launched detached (nohup) by launch_matrix.sh, so it keeps
# running after the SSH session closes. Uploads ONLY trials/ (paragent_projects
# is skipped — it is cloned-disk clutter that duplicates trials/).
#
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
TASK="$(meta task-name)"
BUCKET="$(meta results-bucket)"
HOST="$(hostname)"

export PATH=/home/$USER_NAME/miniconda3/envs/paragent/bin:/home/$USER_NAME/.local/bin:$PATH
cd "$REPO" || exit 1

CODEX_MODEL=gpt-5.5
PROMPT="${PROMPT:-cmpr_eff}"           # override via env, e.g. PROMPT=cmpr_budg
SFS=(${MATRIX_SFS:-1 10 100})         # override via env, e.g. MATRIX_SFS=100
RUN_IDS=(${MATRIX_RUN_IDS:-0 1 2})    # override via env, e.g. MATRIX_RUN_IDS=2
BASH_DEFAULT_TIMEOUT_MS=30000
LOG=$REPO/run_matrix_${TASK}_${PROMPT}.log   # per-prompt log, avoids clobbering
RUN_PY="tasks/${TASK}/run.py"

gsutil -q cp - "$BUCKET/$TASK/STATUS" <<< "MATRIX RUNNING prompt=$PROMPT $HOST $(date -u +%FT%TZ)" || true

declare -i FAILED=0
{
  echo "==== matrix start $(date '+%F %T')  task=$TASK ===="
  for run_id in "${RUN_IDS[@]}"; do
    for sf in "${SFS[@]}"; do
      tag="task=$TASK sf=$sf prompt=$PROMPT run_id=$run_id model=$CODEX_MODEL"

      # Skip any (sf, run_id) that already has a COMPLETED trial — run_id-aware,
      # so re-launching (e.g. sf1/sf10 only) never duplicates a finished run.
      # The trial FOLDER name omits run_id, so key off the per-run jsonl written
      # on successful archive: <task>_vanilla_<prompt>_sf<sf>_<model>_run<id>.jsonl
      # (an incomplete/failed trial lacks this file, so it correctly re-runs).
      shopt -s nullglob
      done_trial=( "tasks/${TASK}/trials/"*"/${TASK}_vanilla_${PROMPT}_sf${sf}_${CODEX_MODEL}_run${run_id}.jsonl" )
      shopt -u nullglob
      if [ "${#done_trial[@]}" -gt 0 ]; then
        echo ">>> SKIP (trial exists): $tag -> ${done_trial[0]%/*}"
        continue
      fi

      echo ""
      echo ">>> RUN $(date '+%F %T')  $tag"
      python3 "$RUN_PY" \
        --agent codex --mode vanilla --vanilla-prompt "$PROMPT" \
        --sf "$sf" --model "$CODEX_MODEL" --run_id "$run_id" \
        --bash-default-timeout-ms "$BASH_DEFAULT_TIMEOUT_MS"
      rc=$?
      if [ "$rc" -ne 0 ]; then
        echo "!!! FAILED (exit $rc): $tag"
        FAILED+=1
      fi
    done
  done
  echo "==== matrix end $(date '+%F %T')  failed=$FAILED ===="
} > "$LOG" 2>&1

# upload clean results + log + final status.
# Exclude DuckDB working/spill artifacts (db.duckdb, its .wal, and the
# db.duckdb.tmp/ spill dir which can reach ~20 GB on sf100) so the bucket only
# gets the small text trial files. Mirrors the filter in collect.sh.
UPLOAD_EXCLUDE='.*([^/]*\.duckdb\.tmp/.*|\.(duckdb|db|sqlite|parquet|wal|tmp))$'
gsutil -m rsync -r -x "$UPLOAD_EXCLUDE" "$REPO/tasks/$TASK/trials" "$BUCKET/$TASK/trials" >>"$LOG" 2>&1 || true
gsutil -q cp "$LOG" "$BUCKET/$TASK/run_matrix_${PROMPT}.log" || true
gsutil -q cp - "$BUCKET/$TASK/STATUS" <<< "MATRIX DONE prompt=$PROMPT failed=$FAILED $HOST $(date -u +%FT%TZ)" || true
