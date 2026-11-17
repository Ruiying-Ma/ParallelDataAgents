#!/usr/bin/env bash
#
# Runs ON a worker VM. Executes exactly ONE PostgreSQL trial for TASK at SF,
# then uploads to GCS. PG_MODE selects the run:
#
#   pgloop  (default) : --duckloop wrap_pool_pertable_pg (import psycopg ->
#                       pgloop; tiers are the prebuilt PostgreSQL databases
#                       <task>_sf<sf>_{s1..s5,l1..l5,full}, shared, read through
#                       the `duckloop` role)
#   vanilla           : --backend pg. Before the run the task's full database
#                       is copied to the private database `warehouse`
#                       (CREATE DATABASE ... TEMPLATE ... STRATEGY FILE_COPY),
#                       owned by the `vanilla` role, which may write anything in
#                       it; the copy is dropped after the run.
#
#   agent    : codex (gpt-5.6-sol)
#   prompt   : cmpr_budg                    (override via PROMPT env)
#
# Required env: SF (10 or 100) and RUN_ID. TASK defaults to the VM's task-name
# metadata; set it when the worker holds another task's databases (worker-2:
# fd_hard sf10, worker-5: gender_spending_pattern sf10).
#
# PostgreSQL is manual-start on the workers and must be OFF during DuckDB
# trials (their [no-postgres] guard). This trial is the opposite: it starts
# PostgreSQL COLD (stop, drop the OS page cache, start) right before the agent
# runs -- for vanilla AFTER the copy, so the copy leaves nothing cached (run.py
# drops the OS page cache once more just before launching the agent) -- and
# stops it again afterwards.
#
# Integrity: before the run the tier databases are compared with the worker's
# baseline (parallel_vms/pg_integrity.py check); any difference ABORTS the trial
# (a dirty database is never reused). After the run the check is repeated and
# the result is written to the log and the bucket STATUS (INTEGRITY_OK /
# INTEGRITY_CHANGED).
#
# The vanilla copy can never take a cached database with it: the only database
# this script ever drops is the literal `warehouse`, and only when its database
# comment says it is a vanilla copy ("vanilla copy of <source>"); anything else
# aborts without dropping. CREATE DATABASE ... TEMPLATE only reads the source.
#
# Admin statements run as `sudo -u postgres psql` (no admin password file).
#
# PG_STORAGE picks the PostgreSQL copy (default ssd):
#   ssd : cluster 16/main, port 5432, data dir on the pd-ssd (/mnt/pg)
#   hdd : cluster 16/hdd,  port 5433, data dir on the boot pd-standard disk
#         (/home/pg_hdd, the same disk as the DuckDB cache)
# hdd runs get "_hdd" in their run name; each cluster has its own integrity
# baseline (pg_integrity.py --port). Only the selected cluster is started;
# pg_stop always stops both.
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
PG_MODE="${PG_MODE:-pgloop}"
PG_STORAGE="${PG_STORAGE:-ssd}"
case "$PG_STORAGE" in
  ssd) PG_CLUSTER=main; PG_PORT=5432; PG_MOUNT=/mnt/pg; ST_SEG="" ;;
  hdd) PG_CLUSTER=hdd;  PG_PORT=5433; PG_MOUNT=/;       ST_SEG="_hdd" ;;
  *) echo "PG_STORAGE must be ssd or hdd (got $PG_STORAGE)"; exit 2;;
esac
export PG_STORAGE   # run.py (runner --pg-storage default) follows it
SF="${SF:?set SF=1|2|5|10|20|40|100}"
RUN_ID="${RUN_ID:?set RUN_ID=0|1|2}"
case "$SF" in 1|2|5|10|20|40|100) ;; *) echo "PostgreSQL trials support SF=1|2|5|10|20|40|100 (got $SF)"; exit 2;; esac
TL_ARGS=()
[ -n "${TIME_LIMIT:-}" ] && TL_ARGS+=(--time-limit "$TIME_LIMIT")
BASH_DEFAULT_TIMEOUT_MS=30000
RUN_PY="tasks/${TASK}/run.py"

case "$PG_MODE" in
  pgloop)
    MODE_ARGS=(--duckloop wrap_pool_pertable_pg)
    RUN_NAME="${TASK}_vanilla_${PROMPT}_duckloop_wrap_pool_pertable_pg${ST_SEG}_sf${SF}_${CODEX_MODEL}_run${RUN_ID}"
    LOG="$REPO/run_wrap_pool_pertable_pg${ST_SEG}_${TASK}_${PROMPT}_sf${SF}_run${RUN_ID}.log"
    STATUS_TAG=WRAP_POOL_PERTABLE_PG ;;
  vanilla)
    MODE_ARGS=(--backend pg)
    RUN_NAME="${TASK}_vanilla_${PROMPT}_pg${ST_SEG}_sf${SF}_${CODEX_MODEL}_run${RUN_ID}"
    LOG="$REPO/run_vanilla_pg${ST_SEG}_${TASK}_${PROMPT}_sf${SF}_run${RUN_ID}.log"
    STATUS_TAG=VANILLA_PG ;;
  *) echo "PG_MODE must be pgloop or vanilla (got $PG_MODE)"; exit 2;;
esac
# the task whose cached databases this task reads (runner.py _DB_CACHE_ALIAS)
case "$TASK" in gender_spending_pattern_hard) DB_TASK=gender_spending_pattern_3;; *) DB_TASK="$TASK";; esac
VANILLA_SRC="${DB_TASK}_sf${SF}_full"
VANILLA_LABEL="vanilla copy of ${VANILLA_SRC}"

pg_stop() {  # BOTH clusters: only one may run at a time
  sudo pg_ctlcluster 16 main stop 2>/dev/null || true
  sudo pg_ctlcluster 16 hdd stop 2>/dev/null || true
  sudo systemctl stop postgresql 'postgresql@*' 2>/dev/null || true
}
pg_cold_start() {  # stop, flush + drop the OS page cache, start; 0 once accepting connections
  pg_stop
  sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
  sudo pg_ctlcluster 16 "$PG_CLUSTER" start
  for _ in $(seq 1 30); do pg_isready -h localhost -p "$PG_PORT" -q && return 0; sleep 2; done
  return 1
}
psql_admin() { sudo -n -u postgres psql -p "$PG_PORT" -XAtq -v ON_ERROR_STOP=1 "$@"; }

drop_vanilla_copy() {
  # Drops ONLY the database literally named `warehouse`, and only if its comment
  # marks it as a vanilla copy. 0 = dropped or absent; 1 = refused / failed.
  local label
  label="$(psql_admin -d postgres -c "SELECT coalesce(shobj_description(oid, 'pg_database'), '<no label>') FROM pg_database WHERE datname = 'warehouse'")" || return 1
  [ -z "$label" ] && return 0
  case "$label" in
    "vanilla copy of "*) ;;
    *) echo "[vanilla] REFUSED: database 'warehouse' is not a vanilla copy (comment: $label); not dropping"; return 1;;
  esac
  psql_admin -d postgres \
    -c "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = 'warehouse'" >/dev/null || return 1
  local t0=$SECONDS
  psql_admin -d postgres -c "DROP DATABASE warehouse" || return 1
  echo "[vanilla] dropped warehouse ($label) in $((SECONDS - t0))s"
}

make_vanilla_copy() {
  local size avail t0
  size="$(psql_admin -d postgres -c "SELECT pg_database_size('${VANILLA_SRC}')")" || return 1
  avail="$(df --output=avail -B1 "$PG_MOUNT" | tail -1 | tr -d ' ')"
  if [ "$avail" -lt $(( size + size / 10 )) ]; then
    echo "[vanilla] not enough disk: need $(( (size + size / 10) / 1073741824 )) GiB, have $(( avail / 1073741824 )) GiB"
    return 1
  fi
  echo "[vanilla] copying ${VANILLA_SRC} ($(( size / 1073741824 )) GiB) -> warehouse (FILE_COPY)"
  t0=$SECONDS
  psql_admin -d postgres \
    -c "CREATE DATABASE warehouse TEMPLATE \"${VANILLA_SRC}\" STRATEGY FILE_COPY" \
    -c "COMMENT ON DATABASE warehouse IS '${VANILLA_LABEL}'" \
    -c "REVOKE ALL ON DATABASE warehouse FROM PUBLIC" \
    -c "GRANT CONNECT, CREATE, TEMP ON DATABASE warehouse TO vanilla" || return 1
  echo "[vanilla] copy done in $((SECONDS - t0))s"
  # the agent owns everything it can see; the integrity guard's empty `duckloop`
  # schema (copied from the source) is pgloop plumbing, not task data
  psql_admin -d warehouse \
    -c "DROP SCHEMA IF EXISTS duckloop" \
    -c "ALTER SCHEMA public OWNER TO vanilla" \
    -c "DO \$\$ DECLARE r record; BEGIN
          FOR r IN SELECT tablename FROM pg_tables WHERE schemaname = 'public' LOOP
            EXECUTE format('ALTER TABLE public.%I OWNER TO vanilla', r.tablename);
          END LOOP; END \$\$" || return 1
  echo "[vanilla] warehouse: public schema + $(psql_admin -d warehouse -c "SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tableowner = 'vanilla'") tables owned by vanilla"
}

# ── free disk before the run ─────────────────────────────────────────────────
rm -rf /home/$USER_NAME/paragent_projects/* 2>/dev/null || true
find "$REPO/tasks" -path '*/trials/*' -type f \
  \( -name '*.duckdb' -o -name '*.db' -o -name '*.sqlite' -o -name '*.parquet' -o -name '*.wal' -o -name '*.tmp' \) \
  -delete 2>/dev/null || true

gsutil -q cp - "$BUCKET/$TASK/STATUS" \
  <<< "$STATUS_TAG RUNNING $RUN_NAME $HOST $(date -u +%FT%TZ)" || true

(  # a subshell: an `exit` inside ends only this block, so the abort path below still uploads
  echo "==== trial start $(date '+%F %T')  $RUN_NAME ===="
  echo "     sf=$SF mode=$PG_MODE storage=$PG_STORAGE (cluster 16/$PG_CLUSTER, port $PG_PORT) model=$CODEX_MODEL prompt=$PROMPT"

  # ── PostgreSQL: start, integrity pre-check ─────────────────────────────────
  if ! pg_cold_start; then
    echo "[pg] ABORT: PostgreSQL did not come up"; pg_stop; exit 3
  fi
  echo "[integrity] pre-trial check"
  if ! python3 "$REPO/parallel_vms/pg_integrity.py" check --port "$PG_PORT"; then
    echo "[integrity] ABORT: the tier databases differ from the baseline"
    pg_stop; exit 4
  fi

  # ── vanilla: the private copy
  if [ "$PG_MODE" = vanilla ]; then
    if ! drop_vanilla_copy; then
      echo "[vanilla] ABORT: could not clear a leftover warehouse database"; pg_stop; exit 5
    fi
    if ! make_vanilla_copy; then
      echo "[vanilla] ABORT: copy failed"; drop_vanilla_copy; pg_stop; exit 5
    fi
  fi

  # ── cold restart: nothing the check / the copy read stays cached
  if ! pg_cold_start; then
    echo "[pg] ABORT: PostgreSQL did not come back up"; pg_stop; exit 3
  fi
  echo "[pg] PostgreSQL up (cold: OS page cache dropped, fresh shared_buffers)"

  shopt -s nullglob
  done_trial=( "tasks/${TASK}/trials/"*"/${RUN_NAME}.jsonl" )
  shopt -u nullglob
  if [ "${#done_trial[@]}" -gt 0 ]; then
    echo ">>> SKIP (trial exists): ${done_trial[0]%/*}"
  else
    # per-second CPU / memory / disk profile of the run -> system_profile.csv in
    # the trial folder (uploaded with it)
    PROFILE="/home/$USER_NAME/.trial_profile_${RUN_NAME}.csv"
    PROFILE_STOP="$PROFILE.stop"
    rm -f "$PROFILE" "$PROFILE_STOP"
    bash "$REPO/parallel_vms/trial_profiler.sh" "$PROFILE" "$PROFILE_STOP" &
    profiler_pid=$!
    echo "[profile] sampling every 1 s (pid $profiler_pid)"
    python3 "$RUN_PY" \
      --agent codex --mode vanilla --vanilla-prompt "$PROMPT" \
      "${MODE_ARGS[@]}" \
      "${TL_ARGS[@]}" \
      --sf "$SF" --model "$CODEX_MODEL" --run_id "$RUN_ID" \
      --bash-default-timeout-ms "$BASH_DEFAULT_TIMEOUT_MS"
    run_rc=$?
    echo "==== trial end $(date '+%F %T')  rc=$run_rc ===="
    touch "$PROFILE_STOP"; wait "$profiler_pid" 2>/dev/null
    trial_jsonl=( "tasks/${TASK}/trials/"*"/${RUN_NAME}.jsonl" )
    if [ -f "${trial_jsonl[0]}" ] && [ -s "$PROFILE" ]; then
      cp "$PROFILE" "${trial_jsonl[0]%/*}/system_profile.csv"
      echo "[profile] $(($(wc -l < "$PROFILE") - 1)) samples -> ${trial_jsonl[0]%/*}/system_profile.csv"
    else
      echo "[profile] WARNING: no trial folder or empty profile; not saved"
    fi
    rm -f "$PROFILE" "$PROFILE_STOP"
  fi

  if [ "$PG_MODE" = vanilla ]; then
    drop_vanilla_copy || echo "[vanilla] WARNING: warehouse was not dropped"
  fi

  echo "[integrity] post-trial check"
  if python3 "$REPO/parallel_vms/pg_integrity.py" check --port "$PG_PORT"; then
    echo "INTEGRITY_OK" > "$REPO/.pg_integrity_result"
  else
    echo "INTEGRITY_CHANGED" > "$REPO/.pg_integrity_result"
  fi

  pg_stop
  echo "[pg] PostgreSQL stopped"
) > "$LOG" 2>&1
rc_block=$?
INTEGRITY="$(cat "$REPO/.pg_integrity_result" 2>/dev/null || echo INTEGRITY_UNCHECKED)"
rm -f "$REPO/.pg_integrity_result"
if [ "$rc_block" -ne 0 ]; then
  gsutil -q cp "$LOG" "$BUCKET/$TASK/logs/$(basename "$LOG")" || true
  gsutil -q cp - "$BUCKET/$TASK/STATUS" \
    <<< "$STATUS_TAG ABORTED(rc=$rc_block) $RUN_NAME $HOST $(date -u +%FT%TZ)" || true
  exit "$rc_block"
fi

UPLOAD_EXCLUDE='.*([^/]*\.duckdb\.tmp/.*|\.(duckdb|db|sqlite|parquet|wal|tmp))$'
gsutil -m rsync -r -x "$UPLOAD_EXCLUDE" "$REPO/tasks/$TASK/trials" "$BUCKET/$TASK/trials" >>"$LOG" 2>&1 || true
gsutil -q cp "$LOG" "$BUCKET/$TASK/logs/$(basename "$LOG")" || true
gsutil -q cp - "$BUCKET/$TASK/STATUS" \
  <<< "$STATUS_TAG DONE $INTEGRITY $RUN_NAME $HOST $(date -u +%FT%TZ)" || true
