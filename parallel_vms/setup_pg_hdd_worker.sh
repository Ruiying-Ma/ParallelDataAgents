#!/usr/bin/env bash
# One-time PostgreSQL setup for an HDD-only worker (first used on worker-3, 2026-10-11).
# Run ON the worker: bash setup_pg_hdd_worker.sh <path to postgres_config/worker-N/hdd/duckloop.conf>
# Mirrors the other workers' 16/hdd cluster (postgres_config/worker-*/README.md):
#   postgresql-16 (Ubuntu package); the package's default 16/main cluster is dropped
#   (no SSD data disk here); cluster 16/hdd, data /home/pg_hdd/data, port 5433,
#   start.conf manual (never autostarts); conf.d/duckloop.conf; roles pgadmin
#   (superuser, NOLOGIN outside builds) + duckloop (agent); password files
#   ~/pg_cache/.pgpass_{admin,duckloop} (0600, localhost:5433 entries); psql 0750
#   root:postgres; automatic Ubuntu updates disabled. Refuses if a 16/hdd cluster exists.
# Afterwards (control side): PG_STORAGE=hdd PG_REBASELINE=1 bash pg_prepare_worker.sh <vm>
# (pgloop deps, vanilla role, grants, integrity baseline).
set -euo pipefail
CONF="${1:?duckloop.conf path}"
[ -f "$CONF" ] || { echo "no $CONF"; exit 2; }
log() { echo "[$(date -u +%FT%TZ)] $*"; }
if command -v pg_lsclusters >/dev/null && pg_lsclusters -h | awk '{print $2}' | grep -qx hdd; then
  echo "ABORT: cluster 16/hdd already exists"; exit 3; fi

log "disable automatic Ubuntu updates"
sudo systemctl disable --now apt-daily.timer apt-daily-upgrade.timer unattended-upgrades.service 2>&1 | tail -2 || true
printf 'APT::Periodic::Update-Package-Lists "0";\nAPT::Periodic::Unattended-Upgrade "0";\n' \
  | sudo tee /etc/apt/apt.conf.d/99-duckloop-no-auto-upgrade >/dev/null

log "install postgresql-16"
sudo apt-get update -q >/dev/null
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -q postgresql-16 postgresql-client-16 >/dev/null
psql --version

log "drop the package's default 16/main cluster (empty; HDD-only worker)"
if pg_lsclusters -h | awk '{print $2}' | grep -qx main; then sudo pg_dropcluster --stop 16 main; fi
sudo systemctl disable --now postgresql.service 2>&1 | tail -1 || true

log "create 16/hdd at /home/pg_hdd/data, port 5433, manual start"
sudo mkdir -p /home/pg_hdd && sudo chown postgres:postgres /home/pg_hdd && sudo chmod 700 /home/pg_hdd
sudo pg_createcluster 16 hdd -d /home/pg_hdd/data -p 5433 --start-conf=manual >/dev/null
sudo install -o root -g root -m 644 "$CONF" /etc/postgresql/16/hdd/conf.d/duckloop.conf
sudo systemctl disable postgresql@16-hdd.service 2>/dev/null || true
cat /etc/postgresql/16/hdd/start.conf | grep -v '^#' | grep -v '^$'

log "start, create roles + password files"
sudo pg_ctlcluster 16 hdd start
for _ in $(seq 30); do pg_isready -h localhost -p 5433 -q && break; sleep 2; done
mkdir -p ~/pg_cache && chmod 700 ~/pg_cache
umask 077
PWA=$(openssl rand -hex 24); PWD_=$(openssl rand -hex 24)
sudo -u postgres psql -p 5433 -XAtq -v ON_ERROR_STOP=1 \
  -c "CREATE ROLE pgadmin SUPERUSER LOGIN PASSWORD '$PWA'" \
  -c "CREATE ROLE duckloop LOGIN PASSWORD '$PWD_'"
echo "localhost:5433:*:pgadmin:$PWA" > ~/pg_cache/.pgpass_admin
echo "localhost:5433:*:duckloop:$PWD_" > ~/pg_cache/.pgpass_duckloop
chmod 600 ~/pg_cache/.pgpass_admin ~/pg_cache/.pgpass_duckloop
PGPASSFILE=~/pg_cache/.pgpass_admin psql "host=localhost port=5433 user=pgadmin dbname=postgres" -XAtqc "SELECT 'pgadmin login OK'"
PGPASSFILE=~/pg_cache/.pgpass_duckloop psql "host=localhost port=5433 user=duckloop dbname=postgres" -XAtqc "SELECT 'duckloop login OK'"
for k in port shared_buffers random_page_cost effective_io_concurrency jit data_directory; do
  printf "  %s = %s\n" $k "$(sudo -u postgres psql -p 5433 -XAtqc "SHOW $k")"; done
sudo -u postgres psql -p 5433 -XAtq -c "ALTER ROLE pgadmin NOLOGIN"
sudo pg_ctlcluster 16 hdd stop

log "restrict psql to root:postgres 0750"
sudo chown root:postgres /usr/lib/postgresql/16/bin/psql && sudo chmod 0750 /usr/lib/postgresql/16/bin/psql
stat -c '%a %U:%G %n' /usr/lib/postgresql/16/bin/psql
pg_lsclusters
log "DONE"
