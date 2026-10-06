#!/usr/bin/env python3
"""Build small pertable-style sample tiers in a LOCAL test PostgreSQL.

From a DuckDB base database (e.g. tpcds/databases/base_sf1.duckdb), creates
PostgreSQL databases ``<prefix>_s1..sN`` (``--small-rows`` per table) and
``<prefix>_l1..lM`` (``--large-rows`` per table) -- exact uniform reservoir draws
per table, like test_cte_sampling/build_pertable_sample.py -- ANALYZEs them and
writes ``<sidecar-dir>/<db>.sizes.json`` ({"sample": .., "full": ..}). The full
tier is assumed to exist already (``--full-db``). Test-only: refuses to touch an
existing tier database. The DuckDB base is attached READ_ONLY.

    python build_test_tiers.py --pg "host=localhost port=55433 user=postgres" \
        --base tpcds/databases/base_sf1.duckdb --full-db tpcds1 \
        --prefix t1 --sidecar-dir /tmp/.../sidecars
"""
from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path

import duckdb


def psql(conninfo, db, sql):
    subprocess.run(["psql", f"{conninfo} dbname={db}", "-X", "-q", "-v",
                    "ON_ERROR_STOP=1", "-c", sql], check=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pg", required=True)
    ap.add_argument("--base", required=True)
    ap.add_argument("--full-db", required=True)
    ap.add_argument("--prefix", default="t1")
    ap.add_argument("--n-small", type=int, default=3)
    ap.add_argument("--n-large", type=int, default=2)
    ap.add_argument("--small-rows", type=int, default=10_000)
    ap.add_argument("--large-rows", type=int, default=100_000)
    ap.add_argument("--sidecar-dir", required=True)
    a = ap.parse_args()
    sdir = Path(a.sidecar_dir)
    sdir.mkdir(parents=True, exist_ok=True)

    d = duckdb.connect()
    d.execute("INSTALL postgres; LOAD postgres; SET pg_connection_cache = false")
    d.execute(f"ATTACH '{a.base}' AS src (READ_ONLY)")
    tables = [r[0] for r in d.execute(
        "SELECT table_name FROM duckdb_tables() WHERE database_name='src' "
        "ORDER BY 1").fetchall()]
    full = {t: d.execute(f'SELECT count(*) FROM src."{t}"').fetchone()[0]
            for t in tables}

    tiers = ([(f"{a.prefix}_s{i + 1}", a.small_rows) for i in range(a.n_small)]
             + [(f"{a.prefix}_l{i + 1}", a.large_rows) for i in range(a.n_large)])
    for db, rows in tiers:
        psql(a.pg, "postgres", f'CREATE DATABASE "{db}"')
        d.execute(f"ATTACH '{a.pg} dbname={db}' AS pg (TYPE postgres)")
        sample = {}
        for t in tables:
            d.execute(f'CREATE TABLE pg.public."{t}" AS SELECT * FROM src."{t}" '
                      f'USING SAMPLE reservoir({rows} ROWS)')
            sample[t] = min(rows, full[t])
        d.execute("DETACH pg")
        psql(a.pg, db, "VACUUM ANALYZE")
        (sdir / f"{db}.sizes.json").write_text(
            json.dumps({"sample": sample, "full": full}))
        print(f"built {db} ({rows} rows/table)")
    print("done")


if __name__ == "__main__":
    main()
