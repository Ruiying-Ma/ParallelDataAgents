#!/usr/bin/env bash
# Build fd_hard sf10 m1 (join-synopsis, tasks/fd_hard/_sample_db.py) samples + PG tiers.
# Run ON fd_hard's worker (detached; logs to ~/pg_cache/build_fd_m1_sf10.log). Serial;
# refuses to replace anything that exists:
#   1. DuckDB primaries (seed 0) -> ~/db_cache/fd_hard/sf10/
#        db.sample.duckdb__r1_min100000_max100000         (100k store_sales rows)
#        db.sample.large.duckdb__r1_min1000000_max1000000  (1m store_sales rows)
#   2. replicas rep1..4 (seed i) -> samples_var/<key>.rep<i>.seed<i> (make_var_samples.py)
#   3. PostgreSQL 16/hdd (port 5433): fd_hard_sf10_{s1..s5,l1..l5} (build_pg_cache.py),
#      replicas s2..s5 / l2..l5 default_transaction_read_only = on.
# Afterwards (control side): PG_STORAGE=hdd PG_REBASELINE=1 bash pg_prepare_worker.sh <vm>.
set -euo pipefail
T=fd_hard; SF=10
R=$HOME/ParallelAgents
PY=$HOME/miniconda3/envs/paragent/bin/python3
C=$HOME/db_cache/$T/sf$SF
SMALL=db.sample.duckdb__r1_min100000_max100000
LARGE=db.sample.large.duckdb__r1_min1000000_max1000000
log() { echo "[$(date -u +%FT%TZ)] $*"; }
P="sudo -n -u postgres psql -p 5433 -XAtq -v ON_ERROR_STOP=1 -d postgres"
pg_up()   { sudo pg_ctlcluster 16 main stop 2>/dev/null || true
            sudo pg_ctlcluster 16 hdd start 2>/dev/null || true
            for _ in $(seq 1 30); do pg_isready -h localhost -p 5433 -q && return 0; sleep 2; done
            return 1; }
pg_down() { sudo pg_ctlcluster 16 hdd stop 2>/dev/null || true; }
log "===== $T sf$SF m1 samples on $(hostname); disk free $(df -h / | awk 'NR==2{print $4}') ====="
pg_down; sudo pg_ctlcluster 16 main stop 2>/dev/null || true

# ── 1. primaries ──────────────────────────────────────────────────────────────
for spec in "$SMALL 100000" "$LARGE 1000000"; do
  set -- $spec
  if [ -e "$C/$1" ]; then log "$1 exists, skip"; continue; fi
  log "building $1 (seed 0)"
  "$PY" - "$C" "$1" "$2" <<'PYEOF'
import os, shutil, sys, tempfile, time
from pathlib import Path
R = Path.home() / "ParallelAgents"
sys.path.insert(0, str(R / "tasks")); sys.path.insert(0, str(R / "tasks" / "fd_hard"))
import _db_cache, _sample_db as fd
cdir, name, n = Path(sys.argv[1]), sys.argv[2], int(sys.argv[3])
full = cdir / "db.duckdb"
st0 = full.stat()
out_name = name.split("__")[0]
scratch = Path(tempfile.mkdtemp(prefix="fd_m1_", dir=str(Path.home())))
(scratch / "db.duckdb").symlink_to(full)
t = time.time()
built = fd.build(str(scratch / "db.duckdb"), sample_ratio=1.0, min_rows=n, max_rows=n, seed=0)
dst = _db_cache.sample_cache_path("fd_hard", "10", out_name, 1.0, n, n)
assert dst.name == name and not dst.exists(), dst
_db_cache.save_sample("fd_hard", "10", out_name, 1.0, n, n, built)
shutil.rmtree(scratch)
st1 = full.stat()
assert (st0.st_size, st0.st_mtime) == (st1.st_size, st1.st_mtime), "full DB changed"
print(f"[done] {dst.name}  {dst.stat().st_size/1e6:.1f} MB  {time.time()-t:.0f}s", flush=True)
PYEOF
done

# ── 2. replicas ───────────────────────────────────────────────────────────────
for kind in small large; do
  (cd "$R/parallel_vms" && "$PY" make_var_samples.py --task $T --sf $SF --sample $kind --reps 4)
done
ls -la "$C" "$C/samples_var"

# ── 3. PostgreSQL (HDD) ───────────────────────────────────────────────────────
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
todo=""
for t in s1 s2 s3 s4 s5 l1 l2 l3 l4 l5; do
  [ "$($P -c "SELECT count(*) FROM pg_database WHERE datname = '${T}_sf${SF}_$t'")" = 1 ] \
    && log "pg: ${T}_sf${SF}_$t exists, skip" || todo="$todo,$t"
done
todo="${todo#,}"
if [ -n "$todo" ]; then
  log "pg: building [$todo]"
  "$PY" "$R/parallel_vms/build_pg_cache.py" --task $T --sf $SF \
      --pg "host=localhost port=5433 user=pgadmin passfile=$HOME/pg_cache/.pgpass_admin" --only "$todo"
fi
for t in s2 s3 s4 s5 l2 l3 l4 l5; do
  $P -c "ALTER DATABASE \"${T}_sf${SF}_$t\" SET default_transaction_read_only = on" >/dev/null
done
$P -c "SELECT datname || '  ' || pg_size_pretty(pg_database_size(datname)) FROM pg_database WHERE datname LIKE '${T}\_sf${SF}\_%' ORDER BY 1"
restore; trap - EXIT
log "===== DONE; disk free $(df -h / | awk 'NR==2{print $4}') (next: PG_STORAGE=hdd PG_REBASELINE=1 bash pg_prepare_worker.sh <vm>) ====="
