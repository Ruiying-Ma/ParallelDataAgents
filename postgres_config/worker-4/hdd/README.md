# HDD copy of the sf10 tier databases (cluster `16/hdd`)

Created on 2026-10-07 by `parallel_vms/pg_hdd_copy_worker.sh`, which calls `parallel_vms/copy_pg_to_hdd.py`.

| Item | Value |
|---|---|
| Cluster | `16/hdd`, port **5433**, manual start (never autostarts) |
| Data dir | `/home/pg_hdd/data` on the boot **pd-standard** disk, the same disk as `~/db_cache` (DuckDB) |
| Config | `duckloop.conf` here: identical to the SSD cluster's (`../duckloop.conf`) except `port` |
| Contents | the task's **sf10** tier databases only, `<task>_sf10_{full,s1..s5,l1..l5}` |
| Roles | copied from the SSD cluster (`pg_dumpall --roles-only`): same password hashes and attributes |
| Manifest | `~/pg_cache_hdd/<task>/sf10/manifest.json` |

How each database was copied: `pg_dump --create` from 5432, then `pg_restore --create -j 4` into 5433. That carries the owner, the ACLs and the database settings (the replicas stay read-only by default). Then `VACUUM (ANALYZE, FREEZE)`.

How each copy was verified against the SSD source:
- relations, columns, indexes, constraints and schemas, with their owners and **effective** ACLs (a NULL ACL is compared as its default);
- database owner, ACL and settings;
- per-table row counts and per-column checksums, computed with parallel query off.

The `duckloop` role was then tested on 5433 through `SET ROLE`: it can read, it can't write base tables, and the replicas are read-only.

Using it: set `PG_STORAGE=hdd` in `runner.py --pg-storage`, the PG worker trial script, the restart driver and `pg_prepare_worker.sh`. Before the first HDD trial, run `PG_STORAGE=hdd bash parallel_vms/pg_prepare_worker.sh <vm>` once, for the HDD grants and the integrity baseline `~/pg_cache/integrity_manifest.5433.json`. Only one cluster may run at a time, and both must be off during DuckDB trials.
