#!/usr/bin/env python3
"""Copy one task's tier databases from the SSD PostgreSQL cluster to the HDD
cluster on the same worker, then verify the copy against the source.

HARNESS-ONLY. Runs ON the worker with both clusters up:
    source  16/main  port 5432  data dir on the pd-ssd  (/mnt/pg/data)
    target  16/hdd   port 5433  data dir on the boot pd-standard disk
                                (/home/pg_hdd/data, the same disk as ~/db_cache)

Per tier database <task>_sf<sf>_{full,s1..s5,l1..l5}:
  1. refuse if it already exists on the target;
  2. pg_dump --create (custom format, to a temp file) from the source, then
     pg_restore --create -j 4 into the target. --create carries the database's
     owner, ACL and settings (e.g. default_transaction_read_only = on on the
     replicas). The restore session overrides that setting via PGOPTIONS so
     the data can load;
  3. VACUUM (ANALYZE, FREEZE), as build_pg_cache.py does (pg_restore does not
     carry planner statistics);
  4. verify source vs target: the same relations and indexes, row counts,
     per-column checksums, table ACLs and owners, schemas, database owner, ACL
     and settings. Parallel query is off for the checksum sessions so
     floating-point sums are evaluated identically on both sides.
Writes ~/pg_cache_hdd/<task>/sf<sf>/manifest.json.

Every statement runs as ``sudo -u postgres`` over the local socket (works
whether or not pg_prepare_worker.sh has made pgadmin NOLOGIN).

Usage: python3 copy_pg_to_hdd.py --task fd_hard --sf 10
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

SRC_PORT, DST_PORT = 5432, 5433
TIERS = ["full", "l1", "l2", "l3", "l4", "l5", "s1", "s2", "s3", "s4", "s5"]
RW = "-c default_transaction_read_only=off"


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def run(cmd, *, env_extra=None, input=None):
    env = dict(os.environ, **(env_extra or {}))
    r = subprocess.run(cmd, capture_output=True, text=True, input=input, env=env, cwd="/")
    if r.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd[:6])}... failed: {r.stderr.strip()[:2000]}")
    return r.stdout


def psql(port, db, sql, *, rw=False, serial=False):
    """Rows of ``sql`` (tab-separated) as postgres on ``port``/``db``."""
    opts = [RW] if rw else []
    if serial:
        opts.append("-c max_parallel_workers_per_gather=0")
    out = run(["sudo", "-n", "-u", "postgres", "env", f"PGOPTIONS={' '.join(opts)}",
               "psql", "-p", str(port), "-d", db, "-XAtq", "-F", "\t",
               "-v", "ON_ERROR_STOP=1", "-c", sql])
    return [ln.split("\t") for ln in out.splitlines() if ln != ""]


def exists(port, db):
    return bool(psql(port, "postgres", f"SELECT 1 FROM pg_database WHERE datname = '{db}'"))


# ── what gets compared ───────────────────────────────────────────────────────
_SYS = "n.nspname NOT IN ('pg_catalog','information_schema','pg_toast') AND n.nspname NOT LIKE 'pg\\_temp%'"

META = {
    "relations": f"SELECT n.nspname, c.relname, c.relkind, pg_get_userbyid(c.relowner), "
                 f"coalesce(c.relacl, acldefault(CASE WHEN c.relkind='S' THEN 's'::\"char\" ELSE 'r'::\"char\" END, c.relowner))::text FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                 f"WHERE {_SYS} AND c.relkind IN ('r','i','v','m','S','p') ORDER BY 1,2",
    "indexes": "SELECT schemaname, indexname, indexdef FROM pg_indexes "
               "WHERE schemaname NOT IN ('pg_catalog','information_schema') ORDER BY 1,2",
    "constraints": f"SELECT n.nspname, c.conname, pg_get_constraintdef(c.oid) FROM pg_constraint c "
                   f"JOIN pg_namespace n ON n.oid=c.connamespace WHERE {_SYS} ORDER BY 1,2",
    "schemas": "SELECT nspname, pg_get_userbyid(nspowner), coalesce(nspacl, acldefault('n', nspowner))::text FROM pg_namespace "
               "WHERE nspname NOT LIKE 'pg\\_%' AND nspname <> 'information_schema' ORDER BY 1",
    "columns": f"SELECT n.nspname, c.relname, a.attnum, a.attname, format_type(a.atttypid, a.atttypmod), "
               f"a.attnotnull FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid "
               f"JOIN pg_namespace n ON n.oid=c.relnamespace WHERE {_SYS} AND c.relkind='r' "
               f"AND a.attnum>0 AND NOT a.attisdropped ORDER BY 1,2,3",
}


def db_props(port, db):
    """Database-level owner, ACL and settings (compared by value, not oid)."""
    owner, acl = psql(port, "postgres",
                      f"SELECT pg_get_userbyid(datdba), coalesce(datacl, acldefault('d', datdba))::text "
                      f"FROM pg_database WHERE datname='{db}'")[0]
    sets = psql(port, "postgres",
                f"SELECT coalesce(r.rolname,'*'), array_to_string(s.setconfig, ',') "
                f"FROM pg_db_role_setting s JOIN pg_database d ON d.oid=s.setdatabase "
                f"LEFT JOIN pg_roles r ON r.oid=s.setrole WHERE d.datname='{db}' ORDER BY 1")
    return {"owner": owner, "acl": acl, "settings": sets}


def checksum_sql(cols):
    """count(*) + per column count(col) and a type-appropriate sum."""
    out = ["count(*)"]
    for name, typ in cols:
        q = '"' + name.replace('"', '""') + '"'
        out.append(f"count({q})")
        t = typ.lower()
        if t.startswith(("integer", "bigint", "smallint", "numeric", "double", "real")):
            out.append(f"sum({q})")
        elif t.startswith(("character", "text")):
            out.append(f"sum(length({q}))")
        elif t == "date":
            out.append(f"sum({q} - DATE '1970-01-01')")
        elif t == "boolean":
            out.append(f"sum(CASE WHEN {q} THEN 1 ELSE 0 END)")
    return ", ".join(out)


def verify(db):
    """Compare source vs target; return (list_of_differences, per-table rows)."""
    diffs = []
    for key, q in META.items():
        a, b = psql(SRC_PORT, db, q), psql(DST_PORT, db, q)
        if a != b:
            diffs.append((key, f"{len(a)} vs {len(b)} rows differ"))
    pa, pb = db_props(SRC_PORT, db), db_props(DST_PORT, db)
    if pa != pb:
        diffs.append(("database", pa, pb))
    cols = {}
    for nsp, rel, _n, att, typ, _nn in psql(SRC_PORT, db, META["columns"]):
        cols.setdefault((nsp, rel), []).append((att, typ))
    rows = {}
    for (nsp, rel), cl in cols.items():
        q = f'SELECT {checksum_sql(cl)} FROM "{nsp}"."{rel}"'
        a = psql(SRC_PORT, db, q, serial=True)[0]
        b = psql(DST_PORT, db, q, serial=True)[0]
        rows[f"{nsp}.{rel}"] = int(a[0])
        if a != b:
            diffs.append(("checksum", f"{nsp}.{rel}", a[:4], b[:4]))
    return diffs, rows


def copy_one(db, tmpdir, verified_before):
    if not exists(SRC_PORT, db):
        raise SystemExit(f"[abort] source database {db} not found on port {SRC_PORT}")
    if exists(DST_PORT, db):
        if verified_before:
            raise SystemExit(f"[refuse] {db} already copied + verified on port {DST_PORT} (never overwrite)")
        # a copy of ours not yet recorded as verified: VACUUM + run the full
        # verification; accept it only if it matches the source completely,
        # else drop it (target-only) and redo the copy.
        t0 = time.perf_counter()
        log(f"{db}: unverified copy exists on port {DST_PORT} -> re-verifying")
        psql(DST_PORT, db, "VACUUM (ANALYZE, FREEZE)", rw=True)
        diffs, rows = verify(db)
        if not diffs:
            size_src = int(psql(SRC_PORT, "postgres", f"SELECT pg_database_size('{db}')")[0][0])
            size_dst = int(psql(DST_PORT, "postgres", f"SELECT pg_database_size('{db}')")[0][0])
            log(f"{db}: existing copy verified  {len(rows)} tables, {sum(rows.values()):,} rows, "
                f"{size_dst/1e9:.2f} GB (src {size_src/1e9:.2f} GB)")
            return {"db": db, "tables": len(rows), "rows": sum(rows.values()), "src_bytes": size_src,
                    "dst_bytes": size_dst, "reverified_existing": True,
                    "verify_s": round(time.perf_counter() - t0, 1), "verified": True}
        log(f"{db}: existing copy differs ({diffs[:3]}) -> dropping and redoing")
        psql(DST_PORT, "postgres", f'DROP DATABASE "{db}" WITH (FORCE)')
    t0 = time.perf_counter()
    dump = Path(tmpdir) / f"{db}.dump"
    run(["sudo", "-n", "-u", "postgres", "pg_dump", "-p", str(SRC_PORT), "--create",
         "-Fc", "-Z", "1", "-f", str(dump), db])
    t_dump = time.perf_counter() - t0
    run(["sudo", "-n", "-u", "postgres", "env", f"PGOPTIONS={RW}",
         "pg_restore", "-p", str(DST_PORT), "--create", "-d", "postgres", "-j", "4",
         "--exit-on-error", str(dump)])
    t_restore = time.perf_counter() - t0 - t_dump
    run(["sudo", "-n", "-u", "postgres", "rm", "-f", str(dump)])
    psql(DST_PORT, db, "VACUUM (ANALYZE, FREEZE)", rw=True)
    t_copy = time.perf_counter() - t0
    diffs, rows = verify(db)
    size_src = int(psql(SRC_PORT, "postgres", f"SELECT pg_database_size('{db}')")[0][0])
    size_dst = int(psql(DST_PORT, "postgres", f"SELECT pg_database_size('{db}')")[0][0])
    if diffs:
        raise SystemExit(f"[verify] FAILED for {db} on port {DST_PORT} (left in place): {diffs[:10]}")
    log(f"{db}: copied + verified  {len(rows)} tables, {sum(rows.values()):,} rows, "
        f"{size_dst/1e9:.2f} GB (src {size_src/1e9:.2f} GB)  dump {t_dump:.0f}s "
        f"restore {t_restore:.0f}s total {time.perf_counter()-t0:.0f}s")
    return {"db": db, "tables": len(rows), "rows": sum(rows.values()), "src_bytes": size_src,
            "dst_bytes": size_dst, "dump_s": round(t_dump, 1), "restore_s": round(t_restore, 1),
            "copy_vacuum_s": round(t_copy, 1), "verified": True}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", required=True)
    ap.add_argument("--sf", default="10")
    ap.add_argument("--tmp", default="/home/pg_hdd/dump", help="dump staging dir (postgres-writable)")
    a = ap.parse_args(argv)
    out = Path.home() / "pg_cache_hdd" / a.task / f"sf{a.sf}"
    out.mkdir(parents=True, exist_ok=True)
    mp = out / "manifest.json"
    man = json.loads(mp.read_text()) if mp.is_file() else {
        "task": a.task, "sf": a.sf, "source": f"port {SRC_PORT} (16/main, pd-ssd)",
        "target": f"port {DST_PORT} (16/hdd, boot pd-standard)", "databases": {}}
    for t in TIERS:
        db = f"{a.task}_sf{a.sf}_{t}"
        if man["databases"].get(t, {}).get("verified") and exists(DST_PORT, db):
            log(f"=== {db}: already copied + verified, skipping")
            continue
        log(f"=== {db}")
        man["databases"][t] = copy_one(db, a.tmp, False)
        (out / "manifest.json").write_text(json.dumps(man, indent=2))
    log(f"ALL DONE: {len(TIERS)} database(s) copied and verified; manifest {out / 'manifest.json'}")


if __name__ == "__main__":
    main()
