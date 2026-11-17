#!/usr/bin/env bash
# Rebuild ONE pertable task's sf10 sample tiers on the HDD cluster (16/hdd, port
# 5433) with sf100's per-table sizes: small s1..s5 = the existing pertable100k
# draws, large l1..l5 = new pertable1m draws. Run ON the worker holding the task:
#
#   bash rebuild_sf10_pertable_hdd.sh <task>      (gender_spending_pattern | correlated_pairs)
#
# Backups (nothing is deleted or overwritten):
#   * DuckDB: the existing pertable10k / pertable100k files are untouched; the new
#     pertable1m files are new names (build_pertable_sample.py refuses to overwrite);
#   * PostgreSQL (HDD only): the current tier databases are RENAMED
#     <task>_sf10_s<i> -> ..._s<i>_bak10k, <task>_sf10_l<i> -> ..._l<i>_bak100k, and
#     CONNECT is revoked from PUBLIC / duckloop / vanilla;
#   * sidecars: ~/pg_cache/<task>/sf10 -> ~/pg_cache/<task>/sf10_bak10k100k.
# Then build_pg_cache.py builds the new s1..s5 / l1..l5 (full is untouched).
# Afterwards (control side): PG_STORAGE=hdd PG_REBASELINE=1 bash pg_prepare_worker.sh <vm>
# re-applies grants and takes the new integrity baseline.
# Idempotent: every step skips what is already done, so a rerun resumes.
set -euo pipefail
T="${1:?usage: rebuild_sf10_pertable_hdd.sh <task>}"
R=$HOME/ParallelAgents
PY=$HOME/miniconda3/envs/paragent/bin/python3
C=$HOME/db_cache/$T/sf10
log() { echo "[$(date -u +%FT%TZ)] $*"; }
P="sudo -n -u postgres psql -p 5433 -XAtq -v ON_ERROR_STOP=1 -d postgres"
pg_up()   { sudo pg_ctlcluster 16 main stop 2>/dev/null || true
            sudo pg_ctlcluster 16 hdd start 2>/dev/null || true
            for _ in $(seq 1 30); do pg_isready -h localhost -p 5433 -q && return 0; sleep 2; done
            return 1; }
pg_down() { sudo pg_ctlcluster 16 hdd stop 2>/dev/null || true; }

log "===== rebuild $T sf10 (HDD) on $(hostname) ====="
[ -f "$C/db.duckdb" ] || { log "ABORT: no $C/db.duckdb"; exit 2; }
[ -f "$C/db.sample.pertable100k.duckdb" ] || { log "ABORT: no pertable100k primary"; exit 2; }

# ── 1. new DuckDB large draws (PostgreSQL off: no memory contention) ─────────
pg_down
for out in db.sample.pertable1m.duckdb db.sample.pertable1m.rep{1..4}.duckdb; do
  if [ -f "$C/$out" ]; then log "duckdb: $out exists, skip"; continue; fi
  log "duckdb: building $out"
  "$PY" "$R/test_cte_sampling/build_pertable_sample.py" --task "$T" --sf 10 \
      --rows 1000000 --out "$out" --threads 4 --memory-limit 20GB
  log "duckdb: $out done ($(du -h "$C/$out" | cut -f1))"
done

# ── 2. back up the current HDD tier databases + sidecars ───────────────────────
pg_up || { log "ABORT: PostgreSQL (hdd) did not start"; exit 3; }
if [ "$($P -c "SELECT count(*) FROM pg_database WHERE datname LIKE '${T}\_sf10\_%\_bak%'")" = 0 ]; then
  python3 "$R/parallel_vms/pg_integrity.py" check --port 5433 \
    || { log "ABORT: integrity check failed before the rebuild"; pg_down; exit 4; }
else
  log "pg: backups already exist (resumed run) -- pre-rebuild integrity check was done on the first run"
fi
for i in 1 2 3 4 5; do
  for tier in s l; do
    old="${T}_sf10_${tier}${i}"
    [ "$tier" = s ] && bak="${old}_bak10k" || bak="${old}_bak100k"
    has_bak=$($P -c "SELECT count(*) FROM pg_database WHERE datname = '$bak'")
    has_old=$($P -c "SELECT count(*) FROM pg_database WHERE datname = '$old'")
    if [ "$has_bak" = 1 ]; then
      log "pg: $bak exists (backup done)"
    elif [ "$has_old" = 1 ]; then
      $P -c "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = '$old'" >/dev/null
      $P -c "ALTER DATABASE \"$old\" RENAME TO \"$bak\""
      log "pg: renamed $old -> $bak"
    else
      log "ABORT: neither $old nor $bak exists"; pg_down; exit 5
    fi
    $P -c "REVOKE CONNECT ON DATABASE \"$bak\" FROM PUBLIC, duckloop, vanilla" >/dev/null
  done
done
log "pg: backups have CONNECT revoked from PUBLIC, duckloop, vanilla"
if [ -d "$HOME/pg_cache/$T/sf10" ] && [ ! -d "$HOME/pg_cache/$T/sf10_bak10k100k" ]; then
  mv "$HOME/pg_cache/$T/sf10" "$HOME/pg_cache/$T/sf10_bak10k100k"
  log "sidecars: ~/pg_cache/$T/sf10 -> sf10_bak10k100k"
fi

# ── 3. build the new tiers (pgadmin LOGIN + psql executable only for the build) ─
# build_pg_cache.py runs the psql binary, which pg_prepare_worker.sh restricts to
# root:postgres 0750 (the agent has no DB CLI); lift that for the build only.
PSQL_BIN=/usr/lib/postgresql/16/bin/psql
restore() { $P -c "ALTER ROLE pgadmin NOLOGIN" >/dev/null 2>&1 || true
            sudo chmod 0750 "$PSQL_BIN" || true
            log "restored: pgadmin NOLOGIN, psql mode $(stat -c '%a %U:%G' "$PSQL_BIN")"; }
trap restore EXIT
$P -c "ALTER ROLE pgadmin LOGIN" >/dev/null
sudo chmod 0755 "$PSQL_BIN"
log "pg: building s1..s5 (pertable100k) + l1..l5 (pertable1m)"
"$PY" "$R/parallel_vms/build_pg_cache.py" --task "$T" --sf 10 \
    --pg "host=localhost port=5433 user=pgadmin passfile=$HOME/pg_cache/.pgpass_admin" \
    --only s1,s2,s3,s4,s5,l1,l2,l3,l4,l5
$P -c "SELECT datname || '  ' || pg_size_pretty(pg_database_size(datname)) FROM pg_database WHERE datname LIKE '${T}_sf10%' ORDER BY 1"
restore; trap - EXIT          # PostgreSQL must still be up for ALTER ROLE
pg_down
log "===== DONE $T (next: PG_STORAGE=hdd PG_REBASELINE=1 bash pg_prepare_worker.sh <vm>) ====="
