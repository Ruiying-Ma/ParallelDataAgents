#!/usr/bin/env bash
# Build ONE task's caches for new scale factors on its worker (HDD cluster only).
# Run ON the worker (detached; logs to ~/pg_cache/build_newsf_<task>.log):
#
#   bash build_new_sf_worker.sh <task> "1 2 5 20 40"
#
# Per sf, every step skips what already exists (nothing is ever replaced), so a
# rerun resumes:
#   1. base  tpcds/databases/base_sf<sf>.duckdb: pulled from the bucket if missing;
#   2. full  ~/db_cache/<task>/sf<sf>/db.duckdb: build_full_cache.py (copy base +
#      the task's own transform + verify); an existing one is only verified;
#   3. (gender_spending_pattern / correlated_pairs) per-table samples:
#      pertable100k (S1) + rep1..4, pertable1m (L1) + rep1..4;
#   4. PostgreSQL 16/hdd (port 5433): build_pg_cache.py for the tiers not yet
#      present (fd_hard / hr: full only; gsp / cp: full + s1..s5 + l1..l5), then
#      the replicas s2..s5 / l2..l5 get default_transaction_read_only = on (as
#      the existing tiers); pre-build integrity check as rebuild_sf10_pertable_hdd.sh.
# PostgreSQL is off during the DuckDB steps and stopped at the end.
# Afterwards (control side): PG_STORAGE=hdd PG_REBASELINE=1 bash pg_prepare_worker.sh <vm>.
set -euo pipefail
T="${1:?usage: build_new_sf_worker.sh <task> \"<sfs>\"}"
SFS="${2:?sfs}"
R=$HOME/ParallelAgents
PY=$HOME/miniconda3/envs/paragent/bin/python3
BUCKET=gs://ruiyingm-260511-parallel-exp
BASES=$BUCKET/transfer/tpcds_bases_131   # generated with duckdb 1.3.1 (= the sf1/10/100 bases: INTEGER keys)
log() { echo "[$(date -u +%FT%TZ)] $*"; }
P="sudo -n -u postgres psql -p 5433 -XAtq -v ON_ERROR_STOP=1 -d postgres"
pg_up()   { sudo pg_ctlcluster 16 main stop 2>/dev/null || true
            sudo pg_ctlcluster 16 hdd start 2>/dev/null || true
            for _ in $(seq 1 30); do pg_isready -h localhost -p 5433 -q && return 0; sleep 2; done
            return 1; }
pg_down() { sudo pg_ctlcluster 16 hdd stop 2>/dev/null || true; }
case "$T" in
  gender_spending_pattern|gender_spending_pattern_a|gender_spending_pattern_b|gender_spending_pattern_c|gender_spending_pattern_d|correlated_pairs|correlated_pairs_v1|correlated_pairs_v2) PERTABLE=1 ;;
  fd_hard|fd_hard_a|fd_hard_b|fd_hard_c|habitual_returner_discovery|habitual_returner_discovery_v2|habitual_returner_discovery_v2_v1|trend_diagnosis_a) PERTABLE=0 ;;
  *) log "unsupported task $T"; exit 2 ;;
esac

log "===== $T sfs [$SFS] on $(hostname); disk free $(df -h / | awk 'NR==2{print $4}') ====="
pg_down

# ── 1-3. DuckDB ────────────────────────────────────────────────────────────────
for sf in $SFS; do
  C=$HOME/db_cache/$T/sf$sf
  base=$R/tpcds/databases/base_sf$sf.duckdb
  if [ -f "$base" ]; then log "sf$sf: base present ($(du -h "$base" | cut -f1))"
  else
    log "sf$sf: pulling base from $BASES"
    for _ in $(seq 1 240); do gsutil -q stat "$BASES/base_sf$sf.duckdb" && break; sleep 30; done
    gsutil -q cp "$BASES/base_sf$sf.duckdb" "$base.part"
    mv -n "$base.part" "$base"
    log "sf$sf: base pulled ($(du -h "$base" | cut -f1))"
  fi
  if [ -f "$C/db.duckdb" ]; then
    log "sf$sf: full DB exists -> verify only"
    "$PY" "$R/parallel_vms/build_full_cache.py" --task "$T" --sf "$sf" --verify-only
  else
    log "sf$sf: building full DB"
    "$PY" "$R/parallel_vms/build_full_cache.py" --task "$T" --sf "$sf"
  fi
  if [ "$PERTABLE" = 1 ]; then
    for spec in "100000 db.sample.pertable100k.duckdb" \
                "100000 db.sample.pertable100k.rep1.duckdb" "100000 db.sample.pertable100k.rep2.duckdb" \
                "100000 db.sample.pertable100k.rep3.duckdb" "100000 db.sample.pertable100k.rep4.duckdb" \
                "1000000 db.sample.pertable1m.duckdb" \
                "1000000 db.sample.pertable1m.rep1.duckdb" "1000000 db.sample.pertable1m.rep2.duckdb" \
                "1000000 db.sample.pertable1m.rep3.duckdb" "1000000 db.sample.pertable1m.rep4.duckdb"; do
      set -- $spec
      if [ -f "$C/$2" ]; then log "sf$sf: $2 exists, skip"; continue; fi
      (cd "$R/test_cte_sampling" && "$PY" build_pertable_sample.py --task "$T" --sf "$sf" \
          --rows "$1" --out "$2" --threads 4 --memory-limit 20GB) | tail -2
    done
  fi
done
log "duckdb done; cache: $(du -sh $HOME/db_cache/$T | cut -f1); disk free $(df -h / | awk 'NR==2{print $4}')"

# ── 4. PostgreSQL (HDD cluster) ─────────────────────────────────────────────────
pg_up || { log "ABORT: PostgreSQL (hdd) did not start"; exit 3; }
python3 "$R/parallel_vms/pg_integrity.py" check --port 5433 \
  || { log "ABORT: integrity check failed before the build"; pg_down; exit 4; }
PSQL_BIN=/usr/lib/postgresql/16/bin/psql
restore() { $P -c "ALTER ROLE pgadmin NOLOGIN" >/dev/null 2>&1 || true
            sudo chmod 0750 "$PSQL_BIN" || true
            log "restored: pgadmin NOLOGIN, psql mode $(stat -c '%a %U:%G' "$PSQL_BIN")"
            pg_down; }
trap restore EXIT
$P -c "ALTER ROLE pgadmin LOGIN" >/dev/null
sudo chmod 0755 "$PSQL_BIN"
if [ "$PERTABLE" = 1 ]; then TIERS="full l1 l2 l3 l4 l5 s1 s2 s3 s4 s5"; else TIERS="full"; fi
for sf in $SFS; do
  todo=""
  for t in $TIERS; do
    [ "$($P -c "SELECT count(*) FROM pg_database WHERE datname = '${T}_sf${sf}_${t}'")" = 1 ] \
      && log "pg sf$sf: ${T}_sf${sf}_${t} exists, skip" || todo="$todo,$t"
  done
  todo="${todo#,}"
  if [ -n "$todo" ]; then
    log "pg sf$sf: building [$todo]"
    "$PY" "$R/parallel_vms/build_pg_cache.py" --task "$T" --sf "$sf" \
        --pg "host=localhost port=5433 user=pgadmin passfile=$HOME/pg_cache/.pgpass_admin" --only "$todo"
  fi
  for t in s2 s3 s4 s5 l2 l3 l4 l5; do
    db="${T}_sf${sf}_${t}"
    [ "$($P -c "SELECT count(*) FROM pg_database WHERE datname = '$db'")" = 1 ] || continue
    $P -c "ALTER DATABASE \"$db\" SET default_transaction_read_only = on" >/dev/null
  done
done
$P -c "SELECT datname || '  ' || pg_size_pretty(pg_database_size(datname)) FROM pg_database WHERE datname LIKE '${T}\_sf%' ORDER BY 1"
restore; trap - EXIT
log "===== DONE $T; disk free $(df -h / | awk 'NR==2{print $4}') (next: PG_STORAGE=hdd PG_REBASELINE=1 bash pg_prepare_worker.sh <vm>) ====="
