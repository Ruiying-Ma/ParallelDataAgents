#!/usr/bin/env bash
# Runs ON a task worker: build the task's sf1 full database the same way as its sf10 one --
#   1. DuckDB: parallel_vms/build_full_cache.py --task T --sf 1  (base_sf1 copy -> task transform ->
#      ~/db_cache/T/sf1/db.duckdb, read-only; refuses to replace an existing cache; verified vs sf10)
#   2. PostgreSQL (HDD cluster 16/hdd, 5433): build_pg_cache.py --task T --sf 1 --only full -> T_sf1_full
#      (as tda_pg_build.sh: integrity check before, pgadmin LOGIN + psql 0755 only during the build, restored after)
# Grants + the integrity re-baseline are done afterwards from the control side (pg_prepare_worker.sh).
# Usage: build_sf1.sh <task>
set -uo pipefail
T=$1; R=$HOME/ParallelAgents; PY=$HOME/miniconda3/envs/paragent/bin/python3
LOG=$HOME/pg_cache/build_sf1_$T.log; DST=gs://ruiyingm-260511-parallel-exp/abl_parallel_sf1/build/build_sf1_$T.log
: > "$LOG"
( while true; do gsutil -q cp "$LOG" "$DST" 2>/dev/null; sleep 60; done ) & UP=$!
log() { echo "[$(date -u +%FT%TZ)] $*" | tee -a "$LOG"; }
P="sudo -n -u postgres psql -p 5433 -XAtq -v ON_ERROR_STOP=1 -d postgres"
PSQL_BIN=/usr/lib/postgresql/16/bin/psql
rc=1
finish() { $P -c "ALTER ROLE pgadmin NOLOGIN" >/dev/null 2>&1 || true; sudo chmod 0750 "$PSQL_BIN" || true
           log "restored: pgadmin NOLOGIN, psql mode $(stat -c '%a %U:%G' $PSQL_BIN)"
           sudo pg_ctlcluster 16 hdd stop 2>/dev/null || true
           log "pg stopped; disk free $(df -h / | awk 'NR==2{print $4}')"; echo "EXIT=$rc" >> "$LOG"
           kill $UP 2>/dev/null; gsutil -q cp "$LOG" "$DST"; }
trap finish EXIT
log "===== $T sf1 build on $(hostname); disk free $(df -h / | awk 'NR==2{print $4}') ====="

# 1. DuckDB (PostgreSQL off)
sudo pg_ctlcluster 16 hdd stop 2>/dev/null || true
if [ -e "$HOME/db_cache/$T/sf1/db.duckdb" ]; then log "DuckDB sf1 cache exists: keeping it"
else
  cd "$R" && "$PY" parallel_vms/build_full_cache.py --task "$T" --sf 1 >>"$LOG" 2>&1 || { log "ABORT: build_full_cache failed"; exit 1; }
  log "DuckDB sf1 built: $(ls -la $HOME/db_cache/$T/sf1/db.duckdb)"
fi

# 2. PostgreSQL full tier
sudo pg_ctlcluster 16 hdd start 2>/dev/null || true
for _ in $(seq 1 30); do pg_isready -h localhost -p 5433 -q && break; sleep 2; done
pg_isready -h localhost -p 5433 -q || { log "ABORT: PG did not start"; exit 1; }
python3 "$R/parallel_vms/pg_integrity.py" check --port 5433 >>"$LOG" 2>&1 || { log "ABORT: integrity check failed BEFORE the build"; exit 1; }
log "integrity: OK before build"
$P -c "ALTER ROLE pgadmin LOGIN" >/dev/null; sudo chmod 0755 "$PSQL_BIN"
"$PY" "$R/parallel_vms/build_pg_cache.py" --task "$T" --sf 1 --only full \
    --pg "host=localhost port=5433 user=pgadmin passfile=$HOME/pg_cache/.pgpass_admin" >>"$LOG" 2>&1
rc=$?; log "build_pg_cache rc=$rc"
$P -c "SELECT datname || '  ' || pg_size_pretty(pg_database_size(datname)) FROM pg_database WHERE datname LIKE '${T}_sf1_%' ORDER BY 1" | tee -a "$LOG"
