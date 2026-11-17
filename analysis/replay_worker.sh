#!/usr/bin/env bash
# Runs ON a worker VM (nohup): method-A replay of one task's sf10 vanilla trials (replay_vanilla_queries.py).
#   ~/replay/analysis/   the analysis scripts      ~/replay/trials/{duck,pg}/<trial>/   raw_trace.jsonl + work/
#   ~/replay/out/        one JSON per trial (also copied to $BUCKET/replay/<task>/)
# DuckDB trials first, with PostgreSQL OFF; then the HDD cluster with a fresh `warehouse` vanilla copy per
# trial (made exactly like worker_wrap_pool_pertable_pg_trial.sh; only a database named `warehouse` whose
# comment marks it as a vanilla copy is ever dropped). Cached databases are only read. Powers off at the end.
# Usage: replay_worker.sh <task> [poweroff=1]
set -uo pipefail
TASK=$1
POWEROFF=${2:-1}
R=$HOME/replay
BUCKET=gs://ruiyingm-260511-parallel-exp
PY=$HOME/miniconda3/envs/paragent/bin/python
export TMPDIR=$R/tmp PATH=$HOME/miniconda3/envs/paragent/bin:$PATH
mkdir -p "$TMPDIR" "$R/out"
LOG=$R/replay_$TASK.log
exec >>"$LOG" 2>&1
up() { gsutil -q cp "$LOG" "$BUCKET/replay/$TASK/replay_$(hostname).log" || true; }
echo "==== replay start $(date '+%F %T') $TASK"

PG_PORT=5433
VANILLA_SRC="${TASK}_sf10_full"
VANILLA_LABEL="vanilla copy of ${VANILLA_SRC}"
pg_stop() {
  sudo pg_ctlcluster 16 main stop 2>/dev/null || true
  sudo pg_ctlcluster 16 hdd stop 2>/dev/null || true
  sudo systemctl stop postgresql 'postgresql@*' 2>/dev/null || true
}
pg_cold_start() {
  pg_stop
  sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
  sudo pg_ctlcluster 16 hdd start
  for _ in $(seq 1 30); do pg_isready -h localhost -p "$PG_PORT" -q && return 0; sleep 2; done
  return 1
}
psql_admin() { sudo -n -u postgres psql -p "$PG_PORT" -XAtq -v ON_ERROR_STOP=1 "$@"; }
drop_vanilla_copy() {
  local label
  label="$(psql_admin -d postgres -c "SELECT coalesce(shobj_description(oid, 'pg_database'), '<no label>') FROM pg_database WHERE datname = 'warehouse'")" || return 1
  [ -z "$label" ] && return 0
  case "$label" in
    "vanilla copy of "*) ;;
    *) echo "[vanilla] REFUSED: 'warehouse' is not a vanilla copy ($label)"; return 1;;
  esac
  psql_admin -d postgres -c "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = 'warehouse'" >/dev/null || return 1
  psql_admin -d postgres -c "DROP DATABASE warehouse" || return 1
  echo "[vanilla] dropped warehouse ($label)"
}
make_vanilla_copy() {
  local size avail t0=$SECONDS
  size="$(psql_admin -d postgres -c "SELECT pg_database_size('${VANILLA_SRC}')")" || return 1
  avail="$(df --output=avail -B1 / | tail -1 | tr -d ' ')"
  if [ "$avail" -lt $(( size + size / 10 )) ]; then echo "[vanilla] not enough disk"; return 1; fi
  psql_admin -d postgres \
    -c "CREATE DATABASE warehouse TEMPLATE \"${VANILLA_SRC}\" STRATEGY FILE_COPY" \
    -c "COMMENT ON DATABASE warehouse IS '${VANILLA_LABEL}'" \
    -c "REVOKE ALL ON DATABASE warehouse FROM PUBLIC" \
    -c "GRANT CONNECT, CREATE, TEMP ON DATABASE warehouse TO vanilla" || return 1
  psql_admin -d warehouse \
    -c "DROP SCHEMA IF EXISTS duckloop" \
    -c "ALTER SCHEMA public OWNER TO vanilla" \
    -c "DO \$\$ DECLARE r record; BEGIN
          FOR r IN SELECT tablename FROM pg_tables WHERE schemaname = 'public' LOOP
            EXECUTE format('ALTER TABLE public.%I OWNER TO vanilla', r.tablename);
          END LOOP; END \$\$" || return 1
  echo "[vanilla] warehouse copied from ${VANILLA_SRC} in $((SECONDS - t0))s"
}

# ── DuckDB: PostgreSQL off ───────────────────────────────────────────────────
pg_stop
if pgrep -x postgres >/dev/null; then echo "[no-postgres] ABORT duck phase: PostgreSQL still running"; else
  DB=$HOME/db_cache/$TASK/sf10/db.duckdb
  for t in "$R"/trials/duck/*/; do
    t=${t%/}; n=$(basename "$t")
    [ -s "$R/out/$n.json" ] && { echo "skip $n (done)"; continue; }
    sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
    echo "== duck $n $(date '+%T')"
    "$PY" "$R/analysis/replay_vanilla_queries.py" run "$t" --engine duck --db "$DB" --task-files "$R/task_files" --out "$R/out/$n.json"
    gsutil -q cp "$R/out/$n.json" "$BUCKET/replay/$TASK/" || true; up
  done
fi

# ── PostgreSQL: HDD cluster, fresh warehouse per trial ───────────────────────
if ls -d "$R"/trials/pg/*/ >/dev/null 2>&1; then
  if ! pg_cold_start; then echo "[pg] ABORT: PostgreSQL did not come up"; else
    for t in "$R"/trials/pg/*/; do
      t=${t%/}; n=$(basename "$t")
      [ -s "$R/out/$n.json" ] && { echo "skip $n (done)"; continue; }
      echo "== pg $n $(date '+%T')"
      drop_vanilla_copy && make_vanilla_copy || { echo "[vanilla] copy failed, skipping $n"; continue; }
      pg_cold_start || { echo "[pg] restart failed"; break; }
      "$PY" "$R/analysis/replay_vanilla_queries.py" run "$t" --engine pg --task-files "$R/task_files" --out "$R/out/$n.json"
      gsutil -q cp "$R/out/$n.json" "$BUCKET/replay/$TASK/" || true; up
    done
    drop_vanilla_copy
  fi
  pg_stop
fi
echo "==== replay end $(date '+%F %T') $TASK"
up
[ "$POWEROFF" = 1 ] && sudo poweroff
