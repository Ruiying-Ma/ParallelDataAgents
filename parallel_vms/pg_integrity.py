#!/usr/bin/env python3
"""Integrity guard for the cached PostgreSQL tier databases on a worker.

The agent's role (``duckloop``) can read the TPC-DS tables but not change them.
It does keep two write paths that pgloop needs or that Postgres grants every
role: CREATE on the full / s1 / l1 databases (pgloop's per-call scratch
schemas) and its own role settings (``ALTER ROLE duckloop SET ...``). This
script makes sure nothing a trial leaves behind reaches a later trial:

  protect   create an empty schema ``duckloop`` owned by the admin role in every
            tier database. The default search_path is ``"$user", public``, so
            without it the agent could create a ``duckloop`` schema whose tables
            would shadow the TPC-DS tables for every later trial.
  snapshot  record the baseline manifest (refuses to overwrite one unless --force).
  check     compare the current state with the baseline; exit 1 on any
            difference (printed).

The manifest covers, per tier database: owner, ACL and settings; every schema
(owner, ACL); every relation outside the system schemas (kind, owner, ACL,
relfilenode, main-fork size); functions, operators, standalone types, triggers
and rules outside the system schemas; extensions; publications; large objects;
and, globally, every role / database setting (pg_db_role_setting) and the
attributes and memberships of every non-system role (so e.g. the admin role
staying NOLOGIN is checked too). Every statement runs as ``sudo -u postgres
psql`` over the local socket: no password file is involved, and the sandboxed
agent cannot run sudo.

Usage (on the worker, PostgreSQL running):
  python3 parallel_vms/pg_integrity.py {protect|snapshot|check} [--force] [--port 5432|5433]
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

ADMIN = "pgadmin"     # owner of the tier databases and of the protect schema
AGENT = "duckloop"
MANIFEST = Path.home() / "pg_cache" / "integrity_manifest.json"
# The cluster to check (--port): 5432 = 16/main (pd-ssd), 5433 = 16/hdd (boot
# disk, parallel_vms/pg_hdd_copy_worker.sh). Each cluster has its own baseline;
# the 5432 one keeps the original file name.
PORT = 5432


def manifest_path(port):
    return MANIFEST if int(port) == 5432 else MANIFEST.with_name(f"integrity_manifest.{int(port)}.json")
TIER_RE = r"_sf[0-9]+_(full|s[1-5]|l[1-5])$"
SYS_NS = ("nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast') "
          "AND nspname NOT LIKE 'pg\\_temp\\_%' AND nspname NOT LIKE 'pg\\_toast\\_temp\\_%'")


def psql(db, script):
    """Run ``script`` as the postgres superuser on ``db``; return stdout."""
    r = subprocess.run(["sudo", "-n", "-u", "postgres", "psql", "-p", str(PORT), "-XAtq",
                        "-v", "ON_ERROR_STOP=1", "-d", db, "-f", "-"],
                       input=script, text=True, capture_output=True, cwd="/")
    if r.returncode != 0:
        raise RuntimeError(f"psql on {db} failed: {r.stderr.strip()}")
    return r.stdout


class _Db:
    """``rows(q)`` -> the query's rows, each a list of plain JSON values."""

    def __init__(self, db):
        self.db = db

    def rows(self, q):
        # row_to_json -> json (not jsonb) keeps duplicate column names and their
        # order; json_each WITH ORDINALITY turns each row into a value list.
        out = psql(self.db,
                   "SELECT coalesce(json_agg((SELECT json_agg(e.value ORDER BY e.n) "
                   "FROM json_each(row_to_json(t)) WITH ORDINALITY AS e(k, value, n)) "
                   f"ORDER BY t.ord), '[]') FROM (SELECT q.*, row_number() OVER () AS ord "
                   f"FROM ({q}) q) t;")
        return [r[:-1] for r in json.loads(out)]   # drop the ord column


def lit(v):
    return "'" + str(v).replace("'", "''") + "'"


def tier_dbs():
    return [r[0] for r in _Db("postgres").rows(
        f"SELECT datname FROM pg_database WHERE datname ~ {lit(TIER_RE)} ORDER BY 1")]


def db_state(db):
    c = _Db(db)
    rows = lambda q: c.rows(q)  # noqa: E731
    ns = SYS_NS.replace("nspname", "n.nspname")
    return {
        "database": rows("SELECT pg_get_userbyid(datdba), datacl::text, "
                            "datallowconn FROM pg_database WHERE datname = current_database()"),
        "schemas": rows(f"SELECT nspname, pg_get_userbyid(nspowner), nspacl::text "
                           f"FROM pg_namespace WHERE {SYS_NS} ORDER BY 1"),
        "relations": rows(f"SELECT n.nspname, c.relname, c.relkind::text, "
                             f"pg_get_userbyid(c.relowner), c.relacl::text, c.relfilenode, "
                             f"pg_relation_size(c.oid) FROM pg_class c "
                             f"JOIN pg_namespace n ON n.oid = c.relnamespace "
                             f"WHERE {ns} ORDER BY 1, 2"),
        "functions": rows(f"SELECT n.nspname, p.oid::regprocedure::text "
                             f"FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
                             f"WHERE {ns} ORDER BY 1, 2"),
        "operators": rows(f"SELECT n.nspname, o.oid::regoperator::text "
                             f"FROM pg_operator o JOIN pg_namespace n ON n.oid = o.oprnamespace "
                             f"WHERE {ns} ORDER BY 1, 2"),
        "types": rows(f"SELECT n.nspname, t.typname, t.typtype::text "
                         f"FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace "
                         f"WHERE {ns} AND t.typrelid = 0 AND t.typelem = 0 ORDER BY 1, 2"),
        "triggers": rows("SELECT tgrelid::regclass::text, tgname FROM pg_trigger "
                            "WHERE NOT tgisinternal ORDER BY 1, 2"),
        "rules": rows(f"SELECT n.nspname, r.ev_class::regclass::text, r.rulename "
                         f"FROM pg_rewrite r JOIN pg_class c ON c.oid = r.ev_class "
                         f"JOIN pg_namespace n ON n.oid = c.relnamespace "
                         f"WHERE {ns} AND r.rulename <> '_RETURN' ORDER BY 1, 2, 3"),
        "extensions": rows("SELECT extname, extversion, extnamespace::regnamespace::text "
                              "FROM pg_extension ORDER BY 1"),
        "publications": rows("SELECT pubname FROM pg_publication ORDER BY 1"),
        "large_objects": rows("SELECT count(*) FROM pg_largeobject_metadata"),
    }


def global_state():
    c = _Db("postgres")
    rows = lambda q: c.rows(q)  # noqa: E731
    return {
        "db_role_settings": rows("SELECT coalesce(d.datname, '*'), "
                                    "coalesce(pg_get_userbyid(s.setrole), '*'), s.setconfig::text "
                                    "FROM pg_db_role_setting s "
                                    "LEFT JOIN pg_database d ON d.oid = s.setdatabase ORDER BY 1, 2"),
        "roles": rows("SELECT rolname, rolsuper, rolinherit, rolcreaterole, "
                         "rolcreatedb, rolcanlogin, rolreplication, rolbypassrls, "
                         "rolconnlimit FROM pg_roles WHERE rolname !~ '^pg_' ORDER BY 1"),
        "memberships": rows("SELECT pg_get_userbyid(member), pg_get_userbyid(roleid) "
                            "FROM pg_auth_members WHERE pg_get_userbyid(member) !~ '^pg_' "
                            "ORDER BY 1, 2"),
        "databases": tier_dbs(),
    }


def state():
    return {"global": global_state(), "per_db": {db: db_state(db) for db in tier_dbs()}}


def protect():
    for db in tier_dbs():
        psql(db, f"SET default_transaction_read_only = off;\n"
                 f'CREATE SCHEMA IF NOT EXISTS "{AGENT}" AUTHORIZATION "{ADMIN}";\n'
                 f'REVOKE ALL ON SCHEMA "{AGENT}" FROM PUBLIC;\n')
        owner = _Db(db).rows(f"SELECT pg_get_userbyid(nspowner) FROM pg_namespace "
                             f"WHERE nspname = {lit(AGENT)}")[0][0]
        print(f"  {db}: schema {AGENT} owned by {owner}")


def diff(base, cur, path=""):
    out = []
    if isinstance(base, dict) and isinstance(cur, dict):
        for k in sorted(set(base) | set(cur)):
            p = f"{path}/{k}"
            if k not in cur:
                out.append(f"{p}: missing now")
            elif k not in base:
                out.append(f"{p}: new: {json.dumps(cur[k])[:400]}")
            else:
                out += diff(base[k], cur[k], p)
    elif base != cur:
        if isinstance(base, list) and isinstance(cur, list):
            b = {json.dumps(x) for x in base}
            c = {json.dumps(x) for x in cur}
            for x in sorted(b - c):
                out.append(f"{path}: removed {x[:400]}")
            for x in sorted(c - b):
                out.append(f"{path}: added {x[:400]}")
            if b == c:
                out.append(f"{path}: order/duplicates changed")
        else:
            out.append(f"{path}: {json.dumps(base)[:200]} -> {json.dumps(cur)[:200]}")
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["protect", "snapshot", "check"])
    ap.add_argument("--force", action="store_true", help="snapshot: overwrite the baseline")
    ap.add_argument("--port", type=int, default=5432,
                    help="cluster port: 5432 = 16/main (ssd, default), 5433 = 16/hdd")
    a = ap.parse_args()
    global PORT, MANIFEST
    PORT, MANIFEST = a.port, manifest_path(a.port)
    if a.cmd == "protect":
        protect()
    elif a.cmd == "snapshot":
        if MANIFEST.exists() and not a.force:
            sys.exit(f"[integrity] {MANIFEST} exists; refusing to overwrite (use --force)")
        s = state()
        MANIFEST.write_text(json.dumps(s, indent=1))
        print(f"[integrity] baseline written: {MANIFEST} "
              f"({len(s['per_db'])} databases)")
    else:
        if not MANIFEST.exists():
            print(f"[integrity] FAIL: no baseline at {MANIFEST}")
            sys.exit(1)
        d = diff(json.loads(MANIFEST.read_text()), state())
        if d:
            print(f"[integrity] FAIL: {len(d)} difference(s) from the baseline:")
            for line in d:
                print("   ", line)
            sys.exit(1)
        print(f"[integrity] OK: all tier databases match the baseline")


if __name__ == "__main__":
    main()
