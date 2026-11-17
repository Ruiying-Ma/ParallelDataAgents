#!/usr/bin/env python3
"""Check that a task's PostgreSQL tier databases still hold exactly the data of
their DuckDB cache sources (i.e. nothing -- agent or otherwise -- changed them
since build_pg_cache.py built them).

HARNESS-ONLY, read-only. Runs ON the worker with the cluster up:

    python3 verify_pg_vs_duck.py --task gender_spending_pattern --sf 10 [--port 5433]

Per tier database <task>_sf<sf>_{full,s1..s5,l1..l5} (sources as build_pg_cache.source_map):
  * the same base tables as the DuckDB source (no extra / missing relations in
    any non-system schema; the integrity guard's ``duckloop`` schema must be empty);
  * per table: row count + per-column count/sum checksums equal the DuckDB source
    (build_pg_cache.checksum_exprs / same);
  * every table is owned by pgadmin, and no role other than the owner holds a
    privilege beyond SELECT on it;
  * the indexes are exactly the TPC-DS primary keys;
  * replicas s2..s5 / l2..l5: reports default_transaction_read_only.
Every statement runs as ``sudo -u postgres psql`` (parallel query off).
"""
from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_pg_cache as B  # noqa: E402

PORT = 5433


def pg(db, sql):
    r = subprocess.run(["sudo", "-n", "-u", "postgres", "psql", "-p", str(PORT), "-XAtq",
                        "-F", "\t", "-v", "ON_ERROR_STOP=1", "-d", db,
                        "-c", "SET max_parallel_workers_per_gather = 0", "-c", sql],
                       capture_output=True, text=True, cwd="/")
    if r.returncode != 0:
        raise RuntimeError(f"psql failed on {db}: {r.stderr.strip()}\nSQL: {sql[:300]}")
    return [ln.split("\t") for ln in r.stdout.splitlines() if ln != ""]


def verify_tier(task, tier, src: Path, dbname, pk_map):
    import duckdb
    bad = []
    d = duckdb.connect()
    d.execute(f"ATTACH '{src}' AS src (READ_ONLY)")
    tables = d.execute("SELECT schema_name, table_name FROM duckdb_tables() "
                       "WHERE database_name='src' ORDER BY 1, 2").fetchall()
    want = {(B.pg_schema(s), t) for s, t in tables}
    rels = pg(dbname, "SELECT n.nspname, c.relname, c.relkind, pg_get_userbyid(c.relowner), "
                      "coalesce(c.relacl::text, '') FROM pg_class c JOIN pg_namespace n "
                      "ON n.oid = c.relnamespace WHERE n.nspname NOT IN "
                      "('pg_catalog','information_schema','pg_toast') AND n.nspname NOT LIKE 'pg\\_%' "
                      "AND c.relkind IN ('r','v','m','f','p','S')")
    have = {(r[0], r[1]) for r in rels}
    if have != want:
        bad.append(("relations", sorted(have - want), sorted(want - have)))
    for nsp, rel, kind, owner, acl in rels:
        if owner != "pgadmin":
            bad.append(("owner", rel, owner))
        for item in re.findall(r"([^,{}\"]*)=([a-zA-Z*]*)/", acl):
            grantee, privs = item
            if grantee not in ("pgadmin", "") and set(privs) - {"r"}:
                bad.append(("acl", rel, grantee, privs))
            if grantee == "" and privs:
                bad.append(("acl_public", rel, privs))
    dl = pg(dbname, "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                    "WHERE n.nspname = 'duckloop'")
    if dl and dl[0][0] != "0":
        bad.append(("duckloop_schema_not_empty", dl[0][0]))
    idx = pg(dbname, "SELECT indexname FROM pg_indexes WHERE schemaname NOT IN "
                     "('pg_catalog','information_schema') ORDER BY 1")
    want_idx = sorted(t + "_pkey" for _, t in tables if pk_map.get(t))
    if sorted(r[0] for r in idx) != want_idx:
        bad.append(("indexes", sorted(r[0] for r in idx)))
    for sch, t in tables:
        cols = d.execute("SELECT column_name, data_type FROM duckdb_columns() WHERE "
                         "database_name='src' AND schema_name=? AND table_name=? "
                         "ORDER BY column_index", [sch, t]).fetchall()
        dsum = d.execute(f"SELECT {B.checksum_exprs(cols, 'duck')} FROM src.{B.q(sch)}.{B.q(t)}").fetchone()
        psum = pg(dbname, f"SELECT {B.checksum_exprs(cols, 'pg')} FROM {B.q(B.pg_schema(sch))}.{B.q(t)}")[0]
        flags = [False]
        for c, dt in cols:
            flags.append(False)
            if re.match(r"^(INTEGER|BIGINT|SMALLINT|TINYINT|DECIMAL|DOUBLE|FLOAT|VARCHAR|DATE|BOOLEAN)", dt):
                flags.append(dt in ("DOUBLE", "FLOAT"))
        for i, (a, b) in enumerate(zip(dsum, psum)):
            if not B.same(a, b, flags[i]):
                bad.append(("checksum", t, i, str(a), b))
    d.close()
    ro = pg("postgres", "SELECT coalesce(string_agg(array_to_string(s.setconfig, ','), ';'), '') "
                        "FROM pg_db_role_setting s JOIN pg_database d ON d.oid = s.setdatabase "
                        f"WHERE d.datname = '{dbname}' AND s.setrole = 0")
    return bad, len(tables), (ro[0][0] if ro else "")


def main():
    global PORT
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", required=True)
    ap.add_argument("--sf", required=True)
    ap.add_argument("--port", type=int, default=5433)
    ap.add_argument("--only", default="")
    a = ap.parse_args()
    PORT = a.port
    want = [x for x in a.only.split(",") if x] or None
    srcs = B.source_map(a.task, a.sf, Path.home() / "db_cache" / a.task / f"sf{a.sf}", want)
    pk_map = dict(B.TPCDS_PK)
    if a.task in B._SCHEMA_MAP:
        import json
        sm = json.loads(B._SCHEMA_MAP[a.task].read_text())
        pk_map = {sm[t]["table"]: [sm[t]["columns"][c] for c in cols]
                  for t, cols in B.TPCDS_PK.items() if t in sm}
    n_bad = 0
    for tier in ["full", "s1", "s2", "s3", "s4", "s5", "l1", "l2", "l3", "l4", "l5"]:
        if tier not in srcs:
            continue
        dbname = f"{a.task}_sf{a.sf}_{tier}"
        bad, ntab, settings = verify_tier(a.task, tier, srcs[tier], dbname, pk_map)
        n_bad += len(bad)
        print(f"{dbname:45} {'OK ' if not bad else 'BAD'} {ntab} tables  settings=[{settings}]"
              + ("" if not bad else f"  {bad[:10]}"), flush=True)
    print("VERIFY", "OK" if n_bad == 0 else f"FAILED ({n_bad} differences)")
    sys.exit(0 if n_bad == 0 else 1)


if __name__ == "__main__":
    main()
