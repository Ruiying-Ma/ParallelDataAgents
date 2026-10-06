# Postgres on worker-4 (`parallel-worker-4-habitual-returner-discovery`)

Pinned task: **correlated_pairs** (sf100). Set up 2026-10-05.

| Item | Value |
|---|---|
| VM | e2-highmem-4 (4 vCPU, 31 GB RAM), Ubuntu 24.04.4, us-central1-a |
| Postgres | 16.15 (Ubuntu package `postgresql-16`), cluster `16/main`, port 5432 |
| Data disk | `pg-worker-4-correlated-pairs`: pd-ssd, 400 GB, device-name `pgdata` (`/dev/disk/by-id/google-pgdata`), ext4, mounted at `/mnt/pg` by UUID (`nofail`) |
| Data dir | `/mnt/pg/data` |
| Config | packaged defaults + one drop-in: `/etc/postgresql/16/main/conf.d/duckloop.conf` (copied here verbatim) |
| Listen | `localhost` TCP only; `pg_hba`: local = peer, host = scram-sha-256 (packaged default) |
| Roles | `pgadmin` (superuser; build/admin only), `duckloop` (non-superuser; for the wrapper) |
| Passwords | on the worker only: `~/pg_cache/.pgpass_admin`, `~/pg_cache/.pgpass_duckloop` (0600), used via `PGPASSFILE` |
| Build | `parallel_vms/build_pg_cache.py --task correlated_pairs --sf 100 --pg "host=localhost user=pgadmin"` |
| Manifest / sidecars | `~/pg_cache/correlated_pairs/sf100/manifest.json`, `<db>.sizes.json` |

Files here:
- `duckloop.conf`: the drop-in config (the only file changed from the package defaults).
- `pg_hba.conf.effective`: the active (packaged default) `pg_hba.conf`, comments stripped.
- `pg_settings_nondefault.txt`: every setting whose source isn't the built-in default.
- `system.txt`: the version, OS, CPU and memory, the disk, the fstab line and the roles.

Notes:
- Spilling is **allowed** because the Postgres planner already includes `work_mem`-based spill costs in its plans. `temp_file_limit = 100GB` is only a disk-safety cap, and `log_temp_files = 0` logs every spill.
- `wal_level = minimal` and `synchronous_commit = off` are fine because this is a single-node cache that can be rebuilt from the DuckDB cache.
- `jit = off` keeps JIT compile time out of the measured timings.

## OS: automatic updates disabled (2026-10-05)

On 2026-10-05 at 20:02, Ubuntu `unattended-upgrades` restarted Postgres twice on worker-4, which killed an sf100 build mid-COPY. So on every Postgres worker (2, 4, 5):
- `apt-daily.timer`, `apt-daily-upgrade.timer` and `unattended-upgrades.service` are disabled (`systemctl disable --now`);
- `/etc/apt/apt.conf.d/99-duckloop-no-auto-upgrade` sets `APT::Periodic::Update-Package-Lists "0"` and `APT::Periodic::Unattended-Upgrade "0"`.

Security patches therefore only arrive through a manual `sudo apt-get upgrade`, and that may restart Postgres. Don't run it during a build or a timed experiment.

## Postgres does NOT autostart (2026-10-05)

Postgres has to be off whenever a DuckDB experiment runs on this VM, so the environment matches the pre-Postgres trials. So:
- `/etc/postgresql/16/main/start.conf` = `manual`;
- `postgresql.service` and `postgresql@16-main.service` are disabled, so a reboot leaves Postgres off.

Start it only for Postgres work, with `sudo pg_ctlcluster 16 main start`, and stop it afterwards. Every `parallel_vms/worker_*.sh` DuckDB trial script also has a `[no-postgres]` guard that stops Postgres and aborts if it can't.
