#!/usr/bin/env bash
#
# Runs ON a worker. Creates the HDD PostgreSQL cluster (16/hdd, port 5433, data
# dir on the boot pd-standard disk next to ~/db_cache) if missing, copies the
# roles from the SSD cluster (16/main, 5432), then copies + verifies one task's
# sf<SF> tier databases with copy_pg_to_hdd.py, tests the duckloop role on 5433,
# and stops BOTH clusters (manual-start: PG must be off during DuckDB trials).
#
# The HDD cluster's config is the SSD cluster's drop-in duckloop.conf with only
# the port changed, so SSD vs HDD differ in storage only.
#
# Usage (on the worker): bash pg_hdd_copy_worker.sh <task> <sf>
set -euo pipefail
T="${1:?task}"; SF="${2:?sf}"
REPO=/home/ruiying021120/ParallelAgents
HDD=/home/pg_hdd
# on ANY failure, leave both clusters stopped (PG must be off during DuckDB trials)
trap 'rc=$?; if [ $rc -ne 0 ]; then echo "[hdd] FAILED rc=$rc -> stopping both clusters"; sudo pg_ctlcluster 16 hdd stop 2>/dev/null; sudo pg_ctlcluster 16 main stop 2>/dev/null; fi' EXIT

echo "[hdd] $(date -u +%FT%TZ) task=$T sf=$SF"
echo "[hdd] boot disk free: $(df -h / | awk 'NR==2{print $4}')"

# 1. HDD cluster (once per worker)
if ! pg_lsclusters -h | awk '{print $2}' | grep -qx hdd; then
  sudo mkdir -p $HDD/data $HDD/dump
  sudo chown -R postgres:postgres $HDD && sudo chmod 700 $HDD $HDD/data
  sudo pg_createcluster 16 hdd -d $HDD/data -p 5433 --start-conf=manual >/dev/null
  sudo systemctl disable postgresql@16-hdd.service >/dev/null 2>&1 || true
  sed -e 's/^port = 5432/port = 5433/' \
      -e '1,2c # duckloop Postgres cache, HDD copy (16/hdd): identical to 16/main except the port;\n# data dir /home/pg_hdd/data on the boot pd-standard disk (same disk as ~/db_cache).' \
      /etc/postgresql/16/main/conf.d/duckloop.conf | sudo tee /etc/postgresql/16/hdd/conf.d/duckloop.conf >/dev/null
  echo "[hdd] created cluster 16/hdd (port 5433, $HDD/data)"
  NEW_CLUSTER=1
else
  NEW_CLUSTER=0
fi

# 2. start both
sudo pg_ctlcluster 16 main start 2>/dev/null || true
sudo pg_ctlcluster 16 hdd start 2>/dev/null || true
for p in 5432 5433; do for _ in $(seq 1 30); do pg_isready -h localhost -p $p -q && break; sleep 2; done; done
pg_lsclusters

# 3. roles (password hashes, attributes, role settings) from the SSD cluster
if [ "$NEW_CLUSTER" = 1 ]; then
  sudo -u postgres pg_dumpall -p 5432 --roles-only 2>/dev/null \
    | grep -v -E '^(CREATE|ALTER) ROLE postgres( |;)' \
    | sudo -u postgres psql -p 5433 -XAtq -v ON_ERROR_STOP=1 -d postgres >/dev/null
  echo "[hdd] roles copied: $(sudo -u postgres psql -p 5433 -XAtqc "SELECT string_agg(rolname||(CASE WHEN rolcanlogin THEN '' ELSE '(nologin)' END), ' ' ORDER BY rolname) FROM pg_roles WHERE rolname !~ '^pg_' AND rolname <> 'postgres'")"
  # same passwords -> add 5433 entries to the existing pgpass files
  for f in ~/pg_cache/.pgpass_*; do
    grep -q ':5433:' "$f" || sed -n 's/^localhost:5432:/localhost:5433:/p' "$f" >> "$f"
  done
fi

# 4. copy + verify
python3 $REPO/parallel_vms/copy_pg_to_hdd.py --task "$T" --sf "$SF" --tmp $HDD/dump

# 5. duckloop privileges on the HDD copy (as postgres + SET ROLE: works on
#    prepared workers where psql is restricted): read ok, base tables not
#    writable, replicas read-only
for tier in full s1 l2; do DB=${T}_sf${SF}_${tier}
  t=$(sudo -u postgres psql -p 5433 -d $DB -XAtqc "select tablename from pg_tables where schemaname='public' order by 1 limit 1")
  r=$(sudo -u postgres psql -p 5433 -d $DB -XAtq -c "SET ROLE duckloop" -c "select count(*)>0 from \"$t\"" 2>&1 || true)
  w=$(sudo -u postgres psql -p 5433 -d $DB -XAtq -c "SET ROLE duckloop" -c "delete from \"$t\" where false" 2>&1 | grep -o "permission denied\|read-only" | head -1 || true)
  echo "[hdd] $DB @5433: read=$r write_base=${w:-ALLOWED!}"
done
df -h / | tail -1

# 6. both clusters off
sudo pg_ctlcluster 16 hdd stop
sudo pg_ctlcluster 16 main stop
pgrep -x postgres >/dev/null && echo "[hdd] WARNING: postgres still running" || echo "[hdd] both clusters stopped"
echo "[hdd] DONE $(date -u +%FT%TZ)"
