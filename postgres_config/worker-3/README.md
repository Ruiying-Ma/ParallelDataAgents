# Postgres on worker-3 (`parallel-worker-3-gender-spending-pattern-3`)

Pinned task: **trend_diagnosis_v2**. Set up 2026-10-11 with `parallel_vms/setup_pg_hdd_worker.sh`
(then `PG_STORAGE=hdd PG_REBASELINE=1 bash parallel_vms/pg_prepare_worker.sh <vm>`).
**HDD-only worker**: no `16/main` cluster and no pd-ssd data disk (the package's default
`16/main` was dropped).

| Item | Value |
|---|---|
| VM | e2-highmem-4 (4 vCPU, 31 GB RAM), Ubuntu 24.04.4, us-central1-a; boot pd-standard resized 247 -> 500 GB (2026-10-11) |
| Postgres | 16.15 (Ubuntu package `postgresql-16`), cluster **`16/hdd`, port 5433**, `start.conf = manual` |
| Data dir | `/home/pg_hdd/data` on the boot pd-standard disk (same disk as `~/db_cache`) |
| Config | packaged defaults + `/etc/postgresql/16/hdd/conf.d/duckloop.conf` = `hdd/duckloop.conf` here (settings identical to worker-1's `hdd/duckloop.conf`) |
| Listen | `localhost` TCP only; packaged `pg_hba` (local peer, host scram-sha-256) |
| Roles | `pgadmin` (superuser, NOLOGIN outside builds), `duckloop` (agent), `vanilla` (created by pg_prepare_worker.sh) |
| Passwords | on the worker only: `~/pg_cache/.pgpass_{admin,duckloop,vanilla}` (0600, `localhost:5433` entries) |
| psql | `/usr/lib/postgresql/16/bin/psql` 0750 root:postgres (build scripts open it temporarily) |
| OS | apt-daily / apt-daily-upgrade timers + unattended-upgrades disabled; `/etc/apt/apt.conf.d/99-duckloop-no-auto-upgrade` |
| Databases | `trend_diagnosis_v2_sf10_full` (21.31 GB; verified vs `~/db_cache/trend_diagnosis_v2/sf10/db.duckdb`, 24 tables) |
| Integrity baseline | `~/pg_cache/integrity_manifest.5433.json` |

Postgres must be off during DuckDB trials (same rule as every worker).
