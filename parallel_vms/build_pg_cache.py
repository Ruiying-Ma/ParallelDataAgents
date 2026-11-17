#!/usr/bin/env python3
"""Build the PostgreSQL cache for ONE task from its cached DuckDB databases.

HARNESS-ONLY. Copies the task's cached full DB + its 5 small + 5 large sample
draws (see test_cte_sampling/worker_task_map.txt, "SAMPLE INVENTORY") into 11
PostgreSQL databases on the local server:

    <task>_sf<sf>_full        <- db.duckdb
    <task>_sf<sf>_s1 .. s5    <- the 5 small draws (primary first)
    <task>_sf<sf>_l1 .. l5    <- the 5 large draws (primary first)

Per database: CREATE DATABASE <name>_building -> explicit DDL (DuckDB types
mapped 1:1) -> bulk copy through DuckDB's ``postgres`` extension (binary COPY)
-> TPC-DS PRIMARY KEYS ONLY (tools/tpcds.sql, renamed for de-identified tasks)
-> VACUUM (ANALYZE, FREEZE) -> verify (row counts + per-column checksums vs the
DuckDB source, sidecar counts, PK index definitions) -> RENAME to <name>.

Safety (the DuckDB cache is never modified, the PG cache is never overwritten):
  * every DuckDB source is ATTACHed READ_ONLY and stat-fingerprinted
    (size + mtime) before/after; any change aborts;
  * refuses if the final PG database already exists; a stale ``_building``
    database (a previous partial build of ours) is dropped and rebuilt;
  * sidecars + manifest go to a NEW dir (default ~/pg_cache/<task>/sf<sf>/).

The admin role ``pgadmin`` is NOLOGIN outside builds (pg_prepare_worker.sh: the
sandboxed agent can read its password file). Before a build:
``sudo -u postgres psql -c 'ALTER ROLE pgadmin LOGIN'``; afterwards set it back
to NOLOGIN, then re-run pg_prepare_worker.sh (grants) and, since the tier
databases changed, take a new integrity baseline
(``pg_integrity.py protect`` + ``snapshot --force``).

Usage (on the worker holding the task's cache):
    python build_pg_cache.py --task correlated_pairs --sf 100 \
        --pg "host=/var/run/postgresql user=pgadmin"
    python build_pg_cache.py ... --only full,l1      # subset of tiers
    python build_pg_cache.py ... --dry-run           # print the source map only
"""
from __future__ import annotations

import argparse
import decimal
import glob
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent

# ── TPC-DS primary keys, verbatim from the official tools/tpcds.sql ──────────
# (24 tables; dbgen_version has none). Created as
#   ALTER TABLE <t> ADD CONSTRAINT <t>_pkey PRIMARY KEY (<cols>)
# which yields exactly the index an inline ``primary key (...)`` declaration
# yields in PostgreSQL: a UNIQUE btree index named <t>_pkey on <cols> in order.
TPCDS_PK = {
    "customer_address": ["ca_address_sk"],
    "customer_demographics": ["cd_demo_sk"],
    "date_dim": ["d_date_sk"],
    "warehouse": ["w_warehouse_sk"],
    "ship_mode": ["sm_ship_mode_sk"],
    "time_dim": ["t_time_sk"],
    "reason": ["r_reason_sk"],
    "income_band": ["ib_income_band_sk"],
    "item": ["i_item_sk"],
    "store": ["s_store_sk"],
    "call_center": ["cc_call_center_sk"],
    "customer": ["c_customer_sk"],
    "web_site": ["web_site_sk"],
    "store_returns": ["sr_item_sk", "sr_ticket_number"],
    "household_demographics": ["hd_demo_sk"],
    "web_page": ["wp_web_page_sk"],
    "promotion": ["p_promo_sk"],
    "catalog_page": ["cp_catalog_page_sk"],
    "inventory": ["inv_date_sk", "inv_item_sk", "inv_warehouse_sk"],
    "catalog_returns": ["cr_item_sk", "cr_order_number"],
    "web_returns": ["wr_item_sk", "wr_order_number"],
    "web_sales": ["ws_item_sk", "ws_order_number"],
    "catalog_sales": ["cs_item_sk", "cs_order_number"],
    "store_sales": ["ss_item_sk", "ss_ticket_number"],
}

# Tasks whose DB is de-identified (tables/columns renamed): map the PKs through
# the task's committed schema_map.json ({orig_table: {"table": new, "columns": {orig: new}}}).
_SCHEMA_MAP = {
    "correlated_pairs": REPO / "tasks" / "correlated_pairs" / "schema_map.json",
    "correlated_pairs_v1": REPO / "tasks" / "correlated_pairs_v1" / "schema_map.json",
    "correlated_pairs_v2": REPO / "tasks" / "correlated_pairs_v2" / "schema_map.json",
}

# Sample naming per task (verified inventory 2026-10-05). Pertable tasks: per-table
# reservoir row counts per sf (small, large); FK-closure tasks: the param-keyed
# sample names (small key, large key) per sf -- sf100 = regime A, sf10 = the wrap
# per-sf setting 0.01/1k/50k with the harness-default large (10x).
_PERTABLE_TASKS = {"correlated_pairs", "correlated_pairs_v1", "correlated_pairs_v2", "gender_spending_pattern",
                   "gender_spending_pattern_3", "gender_spending_pattern_a",
                   "gender_spending_pattern_b", "gender_spending_pattern_c",
                   "gender_spending_pattern_d", "trend_diagnosis",
                   "trend_diagnosis_hard", "view_reverse_engineering"}
_PERTABLE_ROWS = {"100": ("100k", "1m"), "10": ("10k", "100k")}
# Per-task overrides of _PERTABLE_ROWS. gsp + correlated_pairs at sf10 were rebuilt
# (2026-10-09, HDD cluster 16/hdd only) with sf100's row counts: small = the
# existing pertable100k draws, large = new pertable1m draws. The previous sf10 tier
# databases were kept, renamed <name>_bak10k / <name>_bak100k (CONNECT revoked).
_PERTABLE_ROWS_TASK = {
    ("gender_spending_pattern", "10"): ("100k", "1m"),
    ("correlated_pairs", "10"): ("100k", "1m"),
    # correlated_pairs_v1 sf10 (2026-10-30): the same sizes as cp sf10.
    ("correlated_pairs_v1", "10"): ("100k", "1m"),
    ("correlated_pairs_v2", "10"): ("100k", "1m"),
    # gender_spending_pattern_a sf10 (2026-10-12): the same sizes as gsp sf10.
    ("gender_spending_pattern_a", "10"): ("100k", "1m"),
    # gender_spending_pattern_b sf10 (2026-10-13): the same sizes as gsp sf10.
    ("gender_spending_pattern_b", "10"): ("100k", "1m"),
    # gender_spending_pattern_c / _d sf10 (2026-10-14): the same sizes as gsp sf10.
    ("gender_spending_pattern_c", "10"): ("100k", "1m"),
    ("gender_spending_pattern_d", "10"): ("100k", "1m"),
}
# sf 1/2/5/20/40 (built 2026-10-10, HDD cluster only): the same 100k / 1m per-table
# sizes as sf10 / sf100.
for _t in ("gender_spending_pattern", "correlated_pairs"):
    for _sf in ("1", "2", "5", "20", "40"):
        _PERTABLE_ROWS_TASK[(_t, _sf)] = ("100k", "1m")
# correlated_pairs_v1 sf20 / sf40 (2026-10-30): the same sizes as cp.
for _sf in ("20", "40"):
    _PERTABLE_ROWS_TASK[("gender_spending_pattern_c", _sf)] = ("100k", "1m")   # 2026-10-31
    _PERTABLE_ROWS_TASK[("correlated_pairs_v1", _sf)] = ("100k", "1m")
    _PERTABLE_ROWS_TASK[("correlated_pairs_v2", _sf)] = ("100k", "1m")
_FK_TASKS = {"fd_hard", "fd_hard_a", "fd_hard_b", "fd_hard_c",
             "habitual_returner_discovery", "habitual_returner_discovery_v2",
             "habitual_returner_discovery_v2_v1",
              "trend_diagnosis_v2", "trend_diagnosis_a", "trend_diagnosis_a_c"}
_FK_KEYS = {
    "100": ("db.sample.duckdb__r0.001_min1000_max50000",
            "db.sample.large.duckdb__r0.01_min10000_max500000"),
    "10": ("db.sample.duckdb__r0.01_min1000_max50000",
           "db.sample.large.duckdb__r0.1_min10000_max500000"),
}


# Per-task overrides of _FK_KEYS. fd_hard sf10 (2026-10-10): m1 join-synopsis samples
# (tasks/fd_hard/_sample_db.py) with exactly 100k / 1m store_sales rows (ratio 1,
# min = max = N), seeded (primary seed 0, rep<i> seed i). The previous m0 tiers were
# renamed <name>_m0 (CONNECT revoked).
_FK_KEYS_TASK = {
    ("fd_hard", "10"): ("db.sample.duckdb__r1_min100000_max100000",
                        "db.sample.large.duckdb__r1_min1000000_max1000000"),
    # habitual_returner_discovery_v2 sf10 (2026-10-11): customer-universe samples
    # (tasks/habitual_returner_discovery_v2/_sample_db.py) of exactly 5k / 50k
    # customers, seeded (primary seed 0, rep<i> seed i).
    ("habitual_returner_discovery_v2", "10"): ("db.sample.duckdb__r1_min5000_max5000",
                                               "db.sample.large.duckdb__r1_min50000_max50000"),
    # fd_hard sf20 / sf40 (2026-10-11): m1 samples, same 100k / 1m rows as sf10.
    ("fd_hard", "20"): ("db.sample.duckdb__r1_min100000_max100000",
                        "db.sample.large.duckdb__r1_min1000000_max1000000"),
    ("fd_hard", "40"): ("db.sample.duckdb__r1_min100000_max100000",
                        "db.sample.large.duckdb__r1_min1000000_max1000000"),
    # fd_hard_a / _b / _c sf10 (2026-10-12): same m1 samples (100k / 1m store_sales rows).
    # fd_hard_a sf20 / sf40 (2026-10-30, w6): same m1 samples as sf10.
    ("fd_hard_a", "10"): ("db.sample.duckdb__r1_min100000_max100000",
                        "db.sample.large.duckdb__r1_min1000000_max1000000"),
    ("fd_hard_a", "20"): ("db.sample.duckdb__r1_min100000_max100000",
                        "db.sample.large.duckdb__r1_min1000000_max1000000"),
    ("fd_hard_a", "40"): ("db.sample.duckdb__r1_min100000_max100000",
                        "db.sample.large.duckdb__r1_min1000000_max1000000"),
    ("fd_hard_b", "10"): ("db.sample.duckdb__r1_min100000_max100000",
                        "db.sample.large.duckdb__r1_min1000000_max1000000"),
    ("fd_hard_c", "10"): ("db.sample.duckdb__r1_min100000_max100000",
                        "db.sample.large.duckdb__r1_min1000000_max1000000"),
    # trend_diagnosis_v2 sf10 (2026-10-11): item-universe samples
    # (tasks/trend_diagnosis_v2/_sample_db.py) of exactly 5k / 10k items, seeded.
    ("trend_diagnosis_v2", "10"): ("db.sample.duckdb__r1_min5000_max5000",
                                   "db.sample.large.duckdb__r1_min10000_max10000"),
    # trend_diagnosis_a sf10 (2026-10-14): the same item-universe samples (5k / 10k items).
    # results_main_aug data-scale sweep (2026-10-28): the same sample sizes as sf10
    # at sf2 / sf5 (fd_hard) and sf2 / sf5 / sf40 (hr_v2, td_a).
    **{("fd_hard", _sf): ("db.sample.duckdb__r1_min100000_max100000",
                          "db.sample.large.duckdb__r1_min1000000_max1000000") for _sf in ("2", "5")},
    **{("habitual_returner_discovery_v2", _sf): ("db.sample.duckdb__r1_min5000_max5000",
                                                 "db.sample.large.duckdb__r1_min50000_max50000")
       for _sf in ("2", "5", "20", "40")},
    **{("trend_diagnosis_a", _sf): ("db.sample.duckdb__r1_min5000_max5000",
                                    "db.sample.large.duckdb__r1_min10000_max10000")
       for _sf in ("2", "5", "20", "40")},
    # trend_diagnosis_a_c (2026-10-31): td_a's item-universe sample sizes (5k / 10k items).
    **{("trend_diagnosis_a_c", _sf): ("db.sample.duckdb__r1_min5000_max5000",
                                      "db.sample.large.duckdb__r1_min10000_max10000")
       for _sf in ("10", "20", "40")},
    # habitual_returner_discovery_v2_v1 (2026-10-31): customer-universe samples, sf10 5k / 50k
    # customers; sf20 / sf40 row-matched to sf10's fact rows (as hr_v2's new samples).
    ("habitual_returner_discovery_v2_v1", "10"): ("db.sample.duckdb__r1_min5000_max5000",
                                                  "db.sample.large.duckdb__r1_min50000_max50000"),
    ("habitual_returner_discovery_v2_v1", "20"): ("db.sample.duckdb__r1_min1334_max1334",
                                                  "db.sample.large.duckdb__r1_min13455_max13455"),
    ("habitual_returner_discovery_v2_v1", "40"): ("db.sample.duckdb__r1_min1503_max1503",
                                                  "db.sample.large.duckdb__r1_min14931_max14931"),
}


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ── source map ───────────────────────────────────────────────────────────────
def _one(pattern):
    hits = [p for p in sorted(glob.glob(pattern)) if not p.endswith(".sizes.json")]
    if len(hits) != 1:
        raise SystemExit(f"[abort] expected exactly 1 file for {pattern}, got {hits}")
    return Path(hits[0])


def source_map(task, sf, cdir: Path, want=None) -> dict:
    """{tier: duckdb source path} for full, s1..s5, l1..l5 (only ``want`` if given:
    ``want == ["full"]`` needs no sample naming, e.g. fd_hard / hr at a new sf)."""
    sf = str(sf)
    m = {"full": cdir / "db.duckdb"}
    if want is not None and set(want) <= {"full"}:
        pass
    elif task in _PERTABLE_TASKS:
        if (task, sf) not in _PERTABLE_ROWS_TASK and sf not in _PERTABLE_ROWS:
            raise SystemExit(f"[abort] no pertable row sizes registered for sf{sf}")
        small, large = _PERTABLE_ROWS_TASK.get((task, sf)) or _PERTABLE_ROWS[sf]
        for i in range(5):
            m[f"s{i+1}"] = cdir / f"db.sample.pertable{small}.rep{i}.duckdb"
        if not m["s1"].exists():   # e.g. pertable100k: primary is the plain name
            m["s1"] = cdir / f"db.sample.pertable{small}.duckdb"
        m["l1"] = cdir / f"db.sample.pertable{large}.duckdb"
        for i in range(1, 5):
            m[f"l{i+1}"] = cdir / f"db.sample.pertable{large}.rep{i}.duckdb"
    elif task in _FK_TASKS:
        if (task, sf) not in _FK_KEYS_TASK and sf not in _FK_KEYS:
            raise SystemExit(f"[abort] no FK sample keys registered for sf{sf}")
        sk, lk = _FK_KEYS_TASK.get((task, sf)) or _FK_KEYS[sf]
        m["s1"], m["l1"] = cdir / sk, cdir / lk
        for i in range(1, 5):
            m[f"s{i+1}"] = _one(str(cdir / "samples_var" / f"{sk}.rep{i}*"))
            m[f"l{i+1}"] = _one(str(cdir / "samples_var" / f"{lk}.rep{i}*"))
    else:
        raise SystemExit(f"[abort] no sample naming known for task {task!r}")
    if want is not None:
        m = {t: p for t, p in m.items() if t in want}
    for t, p in m.items():
        if not p.is_file():
            raise SystemExit(f"[abort] missing source for {t}: {p}")
    return m


def fingerprint(p: Path) -> dict:
    st = p.stat()
    return {"size": st.st_size, "mtime_ns": st.st_mtime_ns}


# ── PostgreSQL helpers (psql for admin statements; DuckDB ext for data) ──────
def psql(conninfo, dbname, sql, *, fetch=False):
    cmd = ["psql", f"{conninfo} dbname={dbname}", "-X", "-q", "-v", "ON_ERROR_STOP=1",
           "-At", "-F", "\t", "-c", sql]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"psql failed on {dbname}: {r.stderr.strip()}\nSQL: {sql[:300]}")
    if fetch:
        return [ln.split("\t") for ln in r.stdout.splitlines() if ln != ""]
    return None


def db_exists(conninfo, name):
    return bool(psql(conninfo, "postgres",
                     f"SELECT 1 FROM pg_database WHERE datname = '{name}'", fetch=True))


_TYPE_MAP = [  # (regex on DuckDB data_type, PostgreSQL type or callable)
    (r"^INTEGER$", "integer"), (r"^BIGINT$", "bigint"), (r"^SMALLINT$", "smallint"),
    (r"^TINYINT$", "smallint"), (r"^DOUBLE$", "double precision"), (r"^FLOAT$", "real"),
    (r"^BOOLEAN$", "boolean"), (r"^DATE$", "date"), (r"^TIME$", "time"),
    (r"^TIMESTAMP$", "timestamp"), (r"^VARCHAR$", "varchar"),
    (r"^DECIMAL\((\d+),(\d+)\)$", lambda m: f"numeric({m.group(1)},{m.group(2)})"),
]


def pg_type(dt):
    for rx, t in _TYPE_MAP:
        m = re.match(rx, dt)
        if m:
            return t(m) if callable(t) else t
    raise SystemExit(f"[abort] unmapped DuckDB type {dt!r}")


def q(ident):
    return '"' + ident.replace('"', '""') + '"'


def pg_schema(sch):
    return "public" if sch == "main" else sch


# ── per-column checksum (identical semantics on both engines) ────────────────
def checksum_exprs(cols, engine):
    """One SELECT list: count(*), then per column count(col) and a value sum.
    numeric -> sum(col); varchar -> sum(length(col)); date -> sum(days since 1970);
    bool -> sum(case when col then 1 else 0 end)."""
    out = ["count(*)"]
    for c, dt in cols:
        qc = q(c)
        out.append(f"count({qc})")
        if re.match(r"^(INTEGER|BIGINT|SMALLINT|TINYINT|DECIMAL|DOUBLE|FLOAT)", dt):
            out.append(f"sum({qc})")
        elif dt == "VARCHAR":
            out.append(f"sum(length({qc}))")
        elif dt == "DATE":
            out.append(f"sum(datediff('day', DATE '1970-01-01', {qc}))" if engine == "duck"
                       else f"sum({qc} - DATE '1970-01-01')")
        elif dt == "BOOLEAN":
            out.append(f"sum(CASE WHEN {qc} THEN 1 ELSE 0 END)")
    return ", ".join(out)


def _num(v):
    if v is None or v == "":
        return None
    return decimal.Decimal(str(v))


def same(a, b, is_float):
    a, b = _num(a), _num(b)
    if a is None or b is None:
        return a is None and b is None
    if is_float:
        return abs(a - b) <= decimal.Decimal("1e-9") * max(abs(a), abs(b), 1)
    return a == b


# ── build one database ───────────────────────────────────────────────────────
def _duck(threads, memory_limit):
    import duckdb
    d = duckdb.connect()
    d.execute(f"PRAGMA threads={int(threads)}")
    d.execute(f"PRAGMA memory_limit='{memory_limit}'")
    d.execute("INSTALL postgres; LOAD postgres")
    # no pooled connections: they would keep the _building db busy and block RENAME
    d.execute("SET pg_connection_cache = false")
    return d


def build_one(conninfo, task, tier, src: Path, dbname, pk_map, sidecar_dir: Path,
              threads, memory_limit):
    building = dbname + "_building"
    if db_exists(conninfo, dbname):
        raise SystemExit(f"[refuse] {dbname} already exists (never overwrite the pg cache)")
    if db_exists(conninfo, building):
        log(f"{tier}: dropping stale partial build {building}")
        psql(conninfo, "postgres", f"DROP DATABASE {q(building)}")
    psql(conninfo, "postgres", f"CREATE DATABASE {q(building)}")

    fp0 = fingerprint(src)
    t_all = time.perf_counter()
    duck = _duck(threads, memory_limit)
    duck.execute(f"ATTACH '{src}' AS src (READ_ONLY)")
    duck.execute(f"ATTACH '{conninfo} dbname={building}' AS pg (TYPE postgres)")
    try:
        tables = duck.execute(
            "SELECT schema_name, table_name FROM duckdb_tables() "
            "WHERE database_name='src' ORDER BY schema_name, table_name").fetchall()
        info = {}
        for sch, t in tables:
            cols = duck.execute(
                "SELECT column_name, data_type FROM duckdb_columns() "
                "WHERE database_name='src' AND schema_name=? AND table_name=? "
                "ORDER BY column_index", [sch, t]).fetchall()
            info[(sch, t)] = cols
            psch = pg_schema(sch)
            ddl = (f"CREATE SCHEMA IF NOT EXISTS {q(psch)}; " if psch != "public" else "")
            ddl += (f"CREATE TABLE {q(psch)}.{q(t)} (" +
                    ", ".join(f"{q(c)} {pg_type(dt)}" for c, dt in cols) + ")")
            psql(conninfo, building, ddl)
        duck.execute("DETACH pg")  # re-attach so DuckDB sees the new tables
        duck.execute(f"ATTACH '{conninfo} dbname={building}' AS pg (TYPE postgres)")

        loaded = {}
        for sch, t in tables:
            t0 = time.perf_counter()
            duck.execute(f"INSERT INTO pg.{q(pg_schema(sch))}.{q(t)} "
                         f"SELECT * FROM src.{q(sch)}.{q(t)}")
            n = duck.execute(f"SELECT count(*) FROM src.{q(sch)}.{q(t)}").fetchone()[0]
            loaded[t] = {"rows": n, "copy_s": round(time.perf_counter() - t0, 1)}
            log(f"{tier}: copied {sch}.{t:24} {n:>13,} rows  ({loaded[t]['copy_s']}s)")
        duck.execute("DETACH pg")

        # PRIMARY KEYS ONLY (TPC-DS), after the load.
        pks = []
        for sch, t in tables:
            cols = pk_map.get(t)
            if not cols:
                log(f"{tier}: no TPC-DS primary key for {t} -> no index")
                continue
            t0 = time.perf_counter()
            psql(conninfo, building,
                 f"ALTER TABLE {q(pg_schema(sch))}.{q(t)} ADD CONSTRAINT {q(t + '_pkey')} "
                 f"PRIMARY KEY ({', '.join(q(c) for c in cols)})")
            pks.append(t)
            loaded[t]["pk_s"] = round(time.perf_counter() - t0, 1)
        t0 = time.perf_counter()
        psql(conninfo, building, "VACUUM (ANALYZE, FREEZE)")
        vac_s = round(time.perf_counter() - t0, 1)
        log(f"{tier}: {len(pks)} primary keys + VACUUM (ANALYZE, FREEZE) ({vac_s}s)")

        # ── verify ──────────────────────────────────────────────────────────
        bad = []
        for sch, t in tables:
            cols = info[(sch, t)]
            dsum = duck.execute(f"SELECT {checksum_exprs(cols, 'duck')} "
                                f"FROM src.{q(sch)}.{q(t)}").fetchone()
            psum = psql(conninfo, building, f"SELECT {checksum_exprs(cols, 'pg')} "
                        f"FROM {q(pg_schema(sch))}.{q(t)}", fetch=True)[0]
            # flags parallel to the select list: count(*), then per col count + maybe sum
            flags = [False]
            for c, dt in cols:
                flags.append(False)
                if re.match(r"^(INTEGER|BIGINT|SMALLINT|TINYINT|DECIMAL|DOUBLE|FLOAT|VARCHAR|DATE|BOOLEAN)", dt):
                    flags.append(dt in ("DOUBLE", "FLOAT"))
            for i, (a, b) in enumerate(zip(dsum, psum)):
                if not same(a, b, flags[i]):
                    bad.append((t, i, str(a), b))
        sidecar_src = Path(str(src) + ".sizes.json")
        sidecar_counts = None
        if sidecar_src.is_file():
            sc = json.loads(sidecar_src.read_text())
            sidecar_counts = sc.get("full") if tier == "full" else sc.get("sample")
        elif tier != "full":
            log(f"{tier}: WARNING no sidecar beside {src.name}")
        if sidecar_counts:
            for t, v in loaded.items():
                if t in sidecar_counts and int(sidecar_counts[t]) != v["rows"]:
                    bad.append((t, "sidecar_rows", sidecar_counts[t], v["rows"]))
        idx = psql(conninfo, building,
                   "SELECT indexname, indexdef FROM pg_indexes "
                   "WHERE schemaname NOT IN ('pg_catalog','information_schema') ORDER BY 1",
                   fetch=True)
        non_pk = [r for r in idx if not r[0].endswith("_pkey")
                  or "CREATE UNIQUE INDEX" not in r[1] or "USING btree" not in r[1]]
        if non_pk or len(idx) != len(pks):
            bad.append(("indexes", "unexpected", non_pk, len(idx)))
    finally:
        try:
            duck.execute("DETACH src")
        except Exception:
            pass
        try:
            duck.execute("DETACH pg")
        except Exception:
            pass
        duck.close()

    fp1 = fingerprint(src)
    if fp0 != fp1:
        raise SystemExit(f"[cache-guard] ABORT: source changed during build: {src} {fp0} -> {fp1}")
    if bad:
        raise SystemExit(f"[verify] FAILED for {building} (left in place for inspection): {bad[:20]}")

    psql(conninfo, "postgres", f"ALTER DATABASE {q(building)} RENAME TO {q(dbname)}")
    size = psql(conninfo, "postgres",
                f"SELECT pg_database_size('{dbname}')", fetch=True)[0][0]
    if sidecar_src.is_file():
        (sidecar_dir / f"{dbname}.sizes.json").write_bytes(sidecar_src.read_bytes())
    elapsed = round(time.perf_counter() - t_all, 1)
    log(f"{tier}: DONE {dbname}  {int(size)/1e9:.2f} GB  {elapsed}s  (verified, renamed)")
    return {"db": dbname, "source": str(src), "source_fp": fp0, "tables": loaded,
            "primary_keys": pks, "pg_bytes": int(size), "vacuum_s": vac_s,
            "build_s": elapsed, "verified": True,
            "indexes": [r[1] for r in idx]}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--task", required=True)
    ap.add_argument("--sf", default="100")
    ap.add_argument("--pg", required=True, help="libpq conninfo WITHOUT dbname (admin role)")
    ap.add_argument("--cache-root", default=str(Path.home() / "db_cache"))
    ap.add_argument("--out-root", default=str(Path.home() / "pg_cache"))
    ap.add_argument("--only", default="", help="comma list of tiers (default: all 11)")
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--memory-limit", default="8GB")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)

    cdir = Path(a.cache_root) / a.task / f"sf{a.sf}"
    order = ["full", "l1", "l2", "l3", "l4", "l5", "s1", "s2", "s3", "s4", "s5"]
    want = None
    if a.only:
        want = [x.strip() for x in a.only.split(",") if x.strip()]
        order = [t for t in order if t in want]
    srcs = source_map(a.task, a.sf, cdir, want)

    pk_map = dict(TPCDS_PK)
    if a.task in _SCHEMA_MAP:
        sm = json.loads(_SCHEMA_MAP[a.task].read_text())
        pk_map = {sm[t]["table"]: [sm[t]["columns"][c] for c in cols]
                  for t, cols in TPCDS_PK.items() if t in sm}

    for t in order:
        log(f"map {t:4} <- {srcs[t]}  ({srcs[t].stat().st_size/1e6:,.0f} MB)")
    if a.dry_run:
        return

    out = Path(a.out_root) / a.task / f"sf{a.sf}"
    out.mkdir(parents=True, exist_ok=True)
    man_path = out / "manifest.json"
    manifest = json.loads(man_path.read_text()) if man_path.is_file() else {
        "task": a.task, "sf": a.sf, "databases": {}}

    for t in order:
        dbname = f"{a.task}_sf{a.sf}_{t}"
        log(f"=== {t}: {srcs[t].name} -> {dbname}")
        res = build_one(a.pg, a.task, t, srcs[t], dbname, pk_map, out,
                        a.threads, a.memory_limit)
        manifest["databases"][t] = res
        man_path.write_text(json.dumps(manifest, indent=2, default=str))
    log(f"ALL DONE: {len(order)} database(s); manifest {man_path}")


if __name__ == "__main__":
    main()
