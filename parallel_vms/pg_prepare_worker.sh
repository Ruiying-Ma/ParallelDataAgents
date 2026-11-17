#!/usr/bin/env bash
#
# One-time preparation of a PostgreSQL worker for `wrap_pool_pertable_pg` trials.
# Control-side: starts the VM (if stopped), and on it
#   1. installs the pgloop client deps into the paragent env
#      (psycopg[binary], pglast -- the versions pgloop was developed against);
#   2. applies the `duckloop` role's grants on EVERY tier database present
#      (<task>_sf<sf>_{full,s1..s5,l1..l5}), idempotently:
#        - CONNECT is revoked from PUBLIC and granted to duckloop;
#        - SELECT on all base tables (USAGE on schema public);
#        - CREATE on the database (per-call scratch schemas) only on full / s1 / l1;
#        - TEMP (the agent's own temporary tables, as DuckDB's read-only
#          connection allows) granted to duckloop on every tier database (no
#          effect on the read-only replicas, where PostgreSQL forbids it anyway);
#      (the grant session turns default_transaction_read_only off for itself:
#      the replica databases s2..s5 / l2..l5 have it on, which stays as is);
#      plus role settings: client_connection_check_interval = 1s (a query whose
#      client died stops), idle_in_transaction_session_timeout = 10min;
#   2b. roles: creates the `vanilla` login role (vanilla trials' private copy;
#      password in ~/pg_cache/.pgpass_vanilla) if missing, and makes the admin
#      role `pgadmin` NOLOGIN: the sandboxed agent can read every file the
#      harness can, so a usable admin password file would hand it a superuser.
#      Admin work runs as `sudo -u postgres psql` instead (the agent cannot sudo).
#      To rebuild a cache with build_pg_cache.py, re-enable pgadmin first
#      (`sudo -u postgres psql -c 'ALTER ROLE pgadmin LOGIN'`, with -p 5433 for hdd) and set NOLOGIN after;
#   2c. psql: makes /usr/lib/postgresql/16/bin/psql executable only by root and
#      the `postgres` OS user (dpkg-statoverride root:postgres 0750, persists
#      across package reinstalls), so the agent has no database CLI -- as with
#      DuckDB, where no CLI is installed. psql itself can't be removed (the
#      server package depends on it) and the harness runs `sudo -u postgres psql`;
#   3. checks that unattended upgrades are disabled (they once restarted
#      PostgreSQL mid-build);
#   4. integrity (parallel_vms/pg_integrity.py): creates an empty admin-owned
#      schema `duckloop` in every tier database (so the agent cannot create one
#      that shadows the TPC-DS tables via search_path "$user"), then records the
#      baseline ~/pg_cache/integrity_manifest.json if none exists yet (every
#      trial checks against it before and after the run); PG_REBASELINE=1
#      re-takes it (after a deliberate change, e.g. new grants);
# then stops PostgreSQL (manual-start: it must be off during DuckDB trials) and
# stops the VM.
#
# PG_STORAGE selects the cluster (default ssd): ssd = 16/main (pd-ssd, port
# 5432), hdd = 16/hdd (boot pd-standard disk, port 5433, created by
# pg_hdd_copy_worker.sh). Grants, roles and the integrity baseline are per
# cluster; the hdd baseline is ~/pg_cache/integrity_manifest.5433.json.
#
# Usage: [PG_STORAGE=hdd] bash parallel_vms/pg_prepare_worker.sh <vm>
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
VM="${1:?usage: pg_prepare_worker.sh <vm>}"
case "${PG_STORAGE:-ssd}" in
  ssd) CLUSTER=main; PORT=5432; BASELINE=integrity_manifest.json ;;
  hdd) CLUSTER=hdd;  PORT=5433; BASELINE=integrity_manifest.5433.json ;;
  *) echo "PG_STORAGE must be ssd or hdd"; exit 2 ;;
esac
PSYCOPG_SPEC="psycopg[binary]==3.3.6"
PGLAST_SPEC="pglast==6.16"

ssh_vm() { gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="$1"; }

echo "===== pg_prepare_worker vm=$VM storage=${PG_STORAGE:-ssd} (16/$CLUSTER, port $PORT) $(date -u +%FT%TZ) ====="
HERE="$(dirname "$(readlink -f "$0")")"
gcloud compute instances start "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
n=0
until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command=true >/dev/null 2>&1; do
  n=$((n+1)); [ "$n" -ge 40 ] && { echo "ABORT: no SSH"; exit 1; }; sleep 15
done

ssh_vm "mkdir -p /home/ruiying021120/ParallelAgents/parallel_vms"
gcloud compute scp "$HERE/pg_integrity.py" \
  "$VM:/home/ruiying021120/ParallelAgents/parallel_vms/pg_integrity.py" \
  --project="$PROJECT" --zone="$ZONE" --quiet

ssh_vm "set -e
PY=/home/ruiying021120/miniconda3/envs/paragent/bin/python3
echo '--- 1. client deps'
\$PY -m pip install -q '$PSYCOPG_SPEC' '$PGLAST_SPEC'
\$PY -c 'import psycopg, pglast; print(\"psycopg\", psycopg.__version__, \"pglast\", pglast.__version__)'

echo '--- 2. grants'
sudo pg_ctlcluster 16 $CLUSTER start
for _ in \$(seq 1 30); do pg_isready -h localhost -p $PORT -q && break; sleep 2; done
DBS=\$(sudo -u postgres psql -p $PORT -XAtqc \"SELECT datname FROM pg_database WHERE datname ~ '_sf[0-9]+_(full|s[1-5]|l[1-5])\$' ORDER BY 1\")
echo \"tier databases: \$(echo \$DBS | wc -w)\"
for db in \$DBS; do
  case \"\$db\" in *_full|*_s1|*_l1) create=GRANT; dir=TO;; *) create=REVOKE; dir=FROM;; esac
  sudo -u postgres psql -p $PORT -XAtq -v ON_ERROR_STOP=1 -d \"\$db\" \
    -c \"SET default_transaction_read_only = off\" \
    -c \"REVOKE CONNECT ON DATABASE \\\"\$db\\\" FROM PUBLIC\" \
    -c \"GRANT CONNECT, TEMP ON DATABASE \\\"\$db\\\" TO duckloop\" \
    -c \"\$create CREATE ON DATABASE \\\"\$db\\\" \$dir duckloop\" \
    -c \"GRANT USAGE ON SCHEMA public TO duckloop\" \
    -c \"GRANT SELECT ON ALL TABLES IN SCHEMA public TO duckloop\"
  echo \"  \$db: CONNECT+TEMP+SELECT, CREATE=\$create\"
done
sudo -u postgres psql -p $PORT -XAtq -v ON_ERROR_STOP=1 \
  -c \"ALTER ROLE duckloop SET client_connection_check_interval = '1s'\" \
  -c \"ALTER ROLE duckloop SET idle_in_transaction_session_timeout = '10min'\"
sudo -u postgres psql -p $PORT -XAtqc \"SELECT rolname, rolconfig FROM pg_roles WHERE rolname = 'duckloop'\"

echo '--- 2b. roles'
if [ -z \"\$(sudo -u postgres psql -p $PORT -XAtqc \"SELECT 1 FROM pg_roles WHERE rolname = 'vanilla'\")\" ] \
   || ! grep -q '^localhost:$PORT:' /home/ruiying021120/pg_cache/.pgpass_vanilla 2>/dev/null; then
  PW=\$(openssl rand -hex 24)
  sudo -u postgres psql -p $PORT -XAtq -v ON_ERROR_STOP=1 -c \"DO \\\$\\\$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'vanilla') THEN CREATE ROLE vanilla LOGIN; END IF;
    END \\\$\\\$\" -c \"ALTER ROLE vanilla LOGIN PASSWORD '\$PW'\"
  umask 077; touch /home/ruiying021120/pg_cache/.pgpass_vanilla
  sed -i '/^localhost:$PORT:/d' /home/ruiying021120/pg_cache/.pgpass_vanilla
  echo \"localhost:$PORT:*:vanilla:\$PW\" >> /home/ruiying021120/pg_cache/.pgpass_vanilla
  echo 'vanilla role ready (password file written)'
fi
sudo -u postgres psql -p $PORT -XAtq -v ON_ERROR_STOP=1 -c \"ALTER ROLE pgadmin NOLOGIN\"
sudo -u postgres psql -p $PORT -XAtqc \"SELECT rolname, rolsuper, rolcanlogin, rolpassword IS NOT NULL AS has_pw FROM pg_authid WHERE rolname !~ '^pg_' ORDER BY 1\"

echo '--- 2c. psql restricted to root/postgres'
PSQL=/usr/lib/postgresql/16/bin/psql
sudo dpkg-statoverride --list \$PSQL >/dev/null 2>&1 \
  || sudo dpkg-statoverride --update --add root postgres 0750 \$PSQL
ls -l \$PSQL
if id -nG | tr ' ' '\\n' | grep -qx postgres; then echo 'WARNING: this user is in the postgres group'; fi
if psql --version >/dev/null 2>&1; then echo 'WARNING: psql still runs for this user'; else echo 'psql: not runnable by this user (ok)'; fi
sudo -u postgres psql -p $PORT -XAtqc 'SELECT 1' >/dev/null && echo 'sudo -u postgres psql: ok'

echo '--- 3. unattended upgrades'
systemctl is-enabled apt-daily.timer apt-daily-upgrade.timer unattended-upgrades.service 2>&1 | paste -sd' '
grep -h 'Unattended-Upgrade\|Update-Package-Lists' /etc/apt/apt.conf.d/99-duckloop-no-auto-upgrade 2>/dev/null || echo 'WARNING: 99-duckloop-no-auto-upgrade missing'

echo '--- 4. integrity'
python3 /home/ruiying021120/ParallelAgents/parallel_vms/pg_integrity.py protect --port $PORT
if [ '${PG_REBASELINE:-}' = 1 ]; then
  python3 /home/ruiying021120/ParallelAgents/parallel_vms/pg_integrity.py snapshot --force --port $PORT
elif [ ! -f /home/ruiying021120/pg_cache/$BASELINE ]; then
  python3 /home/ruiying021120/ParallelAgents/parallel_vms/pg_integrity.py snapshot --port $PORT
fi
python3 /home/ruiying021120/ParallelAgents/parallel_vms/pg_integrity.py check --port $PORT

sudo pg_ctlcluster 16 $CLUSTER stop
echo 'PostgreSQL stopped'
"
rc=$?
gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "===== pg_prepare_worker vm=$VM done rc=$rc (VM stopped) ====="
exit $rc
