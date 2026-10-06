# Postgres on worker-5 (`parallel-worker-5-trend-diagnosis`)

Pinned task: **gender_spending_pattern** (sf10). Set up 2026-10-05, with the same config as worker-4. `pg_settings_nondefault.txt` was checked to match worker-4's exactly; only the header comment of `duckloop.conf` differs.

| Item | Value |
|---|---|
| VM | e2-highmem-4 (4 vCPU, 31 GB RAM), Ubuntu 24.04.4, us-central1-a |
| Postgres | 16.15 (Ubuntu package `postgresql-16`), cluster `16/main`, port 5432 |
| Data disk | `pg-worker-5-gender-spending-pattern`: pd-ssd, 400 GB (grown from 100 GB in place on 2026-10-05 for sf100; sf10 DBs kept), device-name `pgdata` (`/dev/disk/by-id/google-pgdata`), ext4, mounted at `/mnt/pg` by UUID (`nofail`) |
| Data dir | `/mnt/pg/data` |
| Config | packaged defaults + one drop-in: `/etc/postgresql/16/main/conf.d/duckloop.conf` (copied here verbatim) |
| Listen | `localhost` TCP only; `pg_hba`: local = peer, host = scram-sha-256 (packaged default) |
| Roles | `pgadmin` (superuser; build/admin only), `duckloop` (non-superuser; for the wrapper) |
| Passwords | on the worker only: `~/pg_cache/.pgpass_admin`, `~/pg_cache/.pgpass_duckloop` (0600), used via `PGPASSFILE` |
| Build | `parallel_vms/build_pg_cache.py --task gender_spending_pattern --sf 10 --pg "host=localhost user=pgadmin"` |
| Manifest / sidecars | `~/pg_cache/gender_spending_pattern/sf10/manifest.json`, `<db>.sizes.json` |

See `../worker-4/README.md` for why the settings are what they are (spilling allowed, minimal WAL, `jit=off`).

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
