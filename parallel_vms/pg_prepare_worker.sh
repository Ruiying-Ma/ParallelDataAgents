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
#        - TEMP is left as is (PUBLIC default);
#      (the grant session turns default_transaction_read_only off for itself:
#      the replica databases s2..s5 / l2..l5 have it on, which stays as is);
#      plus role settings: client_connection_check_interval = 1s (a query whose
#      client died stops), idle_in_transaction_session_timeout = 10min;
#   3. checks that unattended upgrades are disabled (they once restarted
#      PostgreSQL mid-build);
# then stops PostgreSQL (manual-start: it must be off during DuckDB trials) and
# stops the VM.
#
# Usage: bash parallel_vms/pg_prepare_worker.sh <vm>
set -uo pipefail
PROJECT=ruiyingm-260511
ZONE=us-central1-a
VM="${1:?usage: pg_prepare_worker.sh <vm>}"
PSYCOPG_SPEC="psycopg[binary]==3.3.6"
PGLAST_SPEC="pglast==6.16"

ssh_vm() { gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="$1"; }

echo "===== pg_prepare_worker vm=$VM $(date -u +%FT%TZ) ====="
gcloud compute instances start "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
n=0
until timeout 20 gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --quiet --command=true >/dev/null 2>&1; do
  n=$((n+1)); [ "$n" -ge 40 ] && { echo "ABORT: no SSH"; exit 1; }; sleep 15
done

ssh_vm "set -e
PY=/home/ruiying021120/miniconda3/envs/paragent/bin/python3
echo '--- 1. client deps'
\$PY -m pip install -q '$PSYCOPG_SPEC' '$PGLAST_SPEC'
\$PY -c 'import psycopg, pglast; print(\"psycopg\", psycopg.__version__, \"pglast\", pglast.__version__)'

echo '--- 2. grants'
sudo pg_ctlcluster 16 main start
for _ in \$(seq 1 30); do pg_isready -h localhost -p 5432 -q && break; sleep 2; done
DBS=\$(sudo -u postgres psql -XAtqc \"SELECT datname FROM pg_database WHERE datname ~ '_sf[0-9]+_(full|s[1-5]|l[1-5])\$' ORDER BY 1\")
echo \"tier databases: \$(echo \$DBS | wc -w)\"
for db in \$DBS; do
  case \"\$db\" in *_full|*_s1|*_l1) create=GRANT; dir=TO;; *) create=REVOKE; dir=FROM;; esac
  sudo -u postgres psql -XAtq -v ON_ERROR_STOP=1 -d \"\$db\" \
    -c \"SET default_transaction_read_only = off\" \
    -c \"REVOKE CONNECT ON DATABASE \\\"\$db\\\" FROM PUBLIC\" \
    -c \"GRANT CONNECT ON DATABASE \\\"\$db\\\" TO duckloop\" \
    -c \"\$create CREATE ON DATABASE \\\"\$db\\\" \$dir duckloop\" \
    -c \"GRANT USAGE ON SCHEMA public TO duckloop\" \
    -c \"GRANT SELECT ON ALL TABLES IN SCHEMA public TO duckloop\"
  echo \"  \$db: CONNECT+SELECT, CREATE=\$create\"
done
sudo -u postgres psql -XAtq -v ON_ERROR_STOP=1 \
  -c \"ALTER ROLE duckloop SET client_connection_check_interval = '1s'\" \
  -c \"ALTER ROLE duckloop SET idle_in_transaction_session_timeout = '10min'\"
sudo -u postgres psql -XAtqc \"SELECT rolname, rolconfig FROM pg_roles WHERE rolname = 'duckloop'\"

echo '--- 3. unattended upgrades'
systemctl is-enabled apt-daily.timer apt-daily-upgrade.timer unattended-upgrades.service 2>&1 | paste -sd' '
grep -h 'Unattended-Upgrade\|Update-Package-Lists' /etc/apt/apt.conf.d/99-duckloop-no-auto-upgrade 2>/dev/null || echo 'WARNING: 99-duckloop-no-auto-upgrade missing'

sudo pg_ctlcluster 16 main stop
echo 'PostgreSQL stopped'
"
rc=$?
gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE" --quiet 2>/dev/null
echo "===== pg_prepare_worker vm=$VM done rc=$rc (VM stopped) ====="
exit $rc
