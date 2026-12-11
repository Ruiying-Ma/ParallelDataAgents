#!/usr/bin/env python3
"""Shared harness for the CTE-materialization timing tests.

Each test is a ``.sql`` file holding a bare ``WITH ... `` prefix (the CTE chain,
NO trailing SELECT) — exactly the ``prefix`` that duckloop's wrap_pool variant
materializes. This harness times how long it takes to materialize that prefix
*the same way wrap_pool does*:

  * open the (disposable copy of the) sample database READ-WRITE,
  * ``SET max_temp_directory_size='0B'`` (forbid disk spill, like wrap_pool),
  * materialize EVERY CTE of the WITH clause, in declaration order, as its own
    REGULAR table via ``CREATE OR REPLACE TABLE name AS (body)``.

The materialization logic itself is reused verbatim from wrap_pool's shared
module (``duckloop_variants/loop_sample_db/wrap/_materialize.py``,
``materialize_prefix(conn, prefix, temp=False)``) — imported read-only, with
bytecode writing disabled so NOTHING in duckloop_variants/ is modified.

Layout:
    test_cte_sampling/
        common.py                <- this file (shared connect + timing)
        <task>/<test>.sql        <- one file per test = the WITH prefix

Run one test (defaults to the small sample):
    python common.py --task gender_spending_pattern --sql gender_spending_pattern/all_sales.sql

The cached sample lives at ~/db_cache/<task>/sf<sf>/db.sample.duckdb on the
worker VM that primed it (see worker_task_map.txt).
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
CACHE_ROOT = Path.home() / "db_cache"

# wrap_pool materializes via this exact module (the temp= variant).
_MATERIALIZE_SRC = REPO / "duckloop_variants" / "loop_sample_db" / "wrap" / "_materialize.py"

# db variant -> cached-file base name under ~/db_cache/<task>/sf<sf>/. The full DB
# is stored under its exact name; samples are stored under a PARAM-KEYED name
# (``<base>__r<ratio>_min<min>_max<max>``, see tasks/_db_cache.py), so those are
# resolved by globbing the keyed suffix rather than an exact match.
_DB_VARIANTS = ("small", "large", "full")
_SAMPLE_BASE = {"small": "db.sample.duckdb", "large": "db.sample.large.duckdb"}


def db_path(task: str, sf, variant: str) -> Path:
    """Resolve the cached DB path for (task, sf, variant).

    ``full`` -> ``db.duckdb``. ``small``/``large`` -> the single param-keyed
    ``<base>__r..._min..._max...`` sample file (``.sizes.json`` sidecars excluded).
    """
    d = CACHE_ROOT / task / f"sf{sf}"
    if variant == "full":
        return d / "db.duckdb"
    if variant not in _SAMPLE_BASE:
        raise SystemExit(f"unknown --db {variant!r}; choose one of {list(_DB_VARIANTS)}")
    base = _SAMPLE_BASE[variant]
    matches = sorted(p for p in d.glob(f"{base}__*") if not p.name.endswith(".sizes.json"))
    if not matches:
        # Fall back to the bare name so the "not found" error is informative.
        return d / base
    if len(matches) > 1:
        print(f"[warn] multiple {variant} samples in {d}; using {matches[0].name}", file=sys.stderr)
    return matches[0]


# ── cache guard: NEVER overwrite the cached DBs; verify before AND after ───────
# Fingerprint = size + mtime_ns, plus a sha256 content hash for files at/under the
# cap (both samples). The ~29GB full DB exceeds the cap -> stat-only (hashing it
# every test would cost minutes of IO). Any change -> abort loudly.
_HASH_MAX_BYTES = 2 * 1024 ** 3


def fingerprint(path) -> dict:
    """Integrity fingerprint of a cache file: size + mtime_ns (+ sha256 if small)."""
    p = Path(path)
    st = p.stat()
    fp = {"size": st.st_size, "mtime_ns": st.st_mtime_ns}
    if st.st_size <= _HASH_MAX_BYTES:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        fp["sha256"] = h.hexdigest()
    return fp


def guard_paths(*dbs):
    """The cache files whose integrity must be verified for a test: each DB plus
    its ``.sizes.json`` sidecar, if present."""
    out = []
    for db in dbs:
        p = Path(db)
        if p.is_file():
            out.append(p)
        sc = Path(str(db) + ".sizes.json")
        if sc.is_file():
            out.append(sc)
    return out


def snapshot(paths) -> dict:
    return {str(p): fingerprint(p) for p in paths}


def assert_unchanged(before: dict, after: dict, *, where: str = "") -> None:
    """Raise (abort) if any guarded cache file's fingerprint changed."""
    changed = sorted(p for p in before if before[p] != after.get(p))
    if changed:
        raise SystemExit(
            f"[cache-guard] ABORT — cached DB was modified{(' during ' + where) if where else ''}: "
            + ", ".join(Path(p).name for p in changed)
        )


def load_materialize():
    """Import wrap_pool's materialize module read-only (no .pyc written into
    duckloop_variants/, so nothing there is modified)."""
    if not _MATERIALIZE_SRC.is_file():
        raise SystemExit(f"materialize module not found: {_MATERIALIZE_SRC}")
    prev = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec = importlib.util.spec_from_file_location("_cte_materialize_src", _MATERIALIZE_SRC)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.dont_write_bytecode = prev
    return mod


def _connect_like_wrap_pool(path, *, no_spill: bool, memory_limit, threads):
    """Open a sample DB READ-WRITE the way wrap_pool's connect() does."""
    import duckdb

    conn = duckdb.connect(str(path), read_only=False)
    if memory_limit is not None:
        conn.execute(f"PRAGMA memory_limit='{memory_limit}'")
    if threads is not None:
        conn.execute(f"PRAGMA threads={int(threads)}")
    if no_spill:
        # wrap_pool forbids spilling on the sample connection.
        try:
            conn.execute("SET max_temp_directory_size='0B'")
        except Exception:
            pass
    return conn


def time_materialize(prefix_sql: str, src_db: Path, *, repeat: int = 1,
                     no_spill: bool = True, memory_limit=None, threads=None):
    """Materialize ``prefix_sql`` on a disposable copy of ``src_db`` and time it,
    the wrap_pool way (regular tables, read-write). Returns a list of per-run
    dicts: ``{"seconds", "tables": [(name, rows), ...]}``.

    A fresh copy is used per run so repeated timings don't measure OS/DuckDB
    caching of a mutated file — only the materialization work.
    """
    mat = load_materialize()
    if not src_db.is_file():
        raise SystemExit(f"sample DB not found: {src_db}\n"
                         f"(start/pull the worker holding this task's cache — see worker_task_map.txt)")

    # Cache guard: snapshot the source cache file(s) BEFORE touching anything.
    guarded = guard_paths(src_db)
    fp_before = snapshot(guarded)

    runs = []
    for _ in range(repeat):
        with tempfile.TemporaryDirectory() as td:
            work = Path(td) / src_db.name
            shutil.copy2(str(src_db), str(work))
            # copy2 preserves perms; the cached full DB is 0444 (read-only), so
            # make the disposable copy writable before opening it read-write.
            os.chmod(str(work), 0o644)
            conn = _connect_like_wrap_pool(
                work, no_spill=no_spill, memory_limit=memory_limit, threads=threads)
            try:
                t0 = time.perf_counter()
                mat.materialize_prefix(conn, prefix_sql, temp=False)
                elapsed = time.perf_counter() - t0
                # Report the tables that got materialized (declaration order).
                tables = []
                ctes = mat.parse_ctes(conn, prefix_sql) or []
                for name, _body, _aliases in ctes:
                    try:
                        n = conn.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
                    except Exception:
                        n = None
                    tables.append((name, n))
                runs.append({"seconds": elapsed, "tables": tables})
            finally:
                conn.close()

    # Cache guard: verify the source cache file(s) are byte-for-byte unchanged.
    assert_unchanged(fp_before, snapshot(guarded), where=f"materialize on {src_db.name}")
    return runs


def time_compute_only(prefix_sql: str, src_db: Path, *, repeat: int = 1,
                      no_spill: bool = True, memory_limit=None, threads=None):
    """COMPUTE-ONLY control: run the terminal query (WITH ... SELECT * FROM
    <last CTE>) under EXPLAIN ANALYZE on a READ-ONLY handle to ``src_db`` and time
    it. This executes the whole physical plan — every scan, join and the full
    projection of all columns/rows — but writes NOTHING (no table, no temp, no
    client transfer of rows). So it measures 'produce the result relation' with
    the table-write removed; the gap vs time_materialize == the write cost.

    The cache is only ever read, so it is byte-for-byte unchanged.
    """
    import duckdb

    mat = load_materialize()
    if not src_db.is_file():
        raise SystemExit(f"DB not found: {src_db}")
    term = mat.parse_cte_prefix(duckdb.connect(), prefix_sql)
    if not term:
        raise SystemExit("could not parse a WITH-CTE prefix from the sql file")
    query = prefix_sql.rstrip().rstrip(";") + f"\nSELECT * FROM {term[0]}"

    guarded = guard_paths(src_db)
    fp_before = snapshot(guarded)

    runs = []
    for _ in range(repeat):
        conn = duckdb.connect(str(src_db), read_only=True)
        if memory_limit is not None:
            conn.execute(f"PRAGMA memory_limit='{memory_limit}'")
        if threads is not None:
            conn.execute(f"PRAGMA threads={int(threads)}")
        if no_spill:
            try:
                conn.execute("SET max_temp_directory_size='0B'")
            except Exception:
                pass
        try:
            t0 = time.perf_counter()
            conn.execute("EXPLAIN ANALYZE " + query).fetchall()  # runs full plan, writes nothing
            runs.append({"seconds": time.perf_counter() - t0, "tables": []})
        finally:
            conn.close()

    assert_unchanged(fp_before, snapshot(guarded), where=f"compute-only on {src_db.name}")
    return runs


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--task", required=True, help="task name (folder under ~/db_cache)")
    ap.add_argument("--sql", required=True, help="path to the test .sql (a WITH prefix)")
    ap.add_argument("--db", default="small", choices=list(_DB_VARIANTS),
                    help="which cached DB to materialize on (default: small)")
    ap.add_argument("--sf", default="100", help="scale factor (default: 100)")
    ap.add_argument("--repeat", type=int, default=3, help="timed runs (fresh copy each)")
    ap.add_argument("--memory-limit", default="8GB", help="DuckDB memory limit (default: 8GB)")
    ap.add_argument("--threads", type=int, default=8, help="DuckDB threads (default: 8)")
    ap.add_argument("--allow-spill", action="store_true",
                    help="do NOT forbid disk spill (wrap_pool forbids it by default)")
    ap.add_argument("--compute-only", action="store_true",
                    help="COMPUTE-ONLY control: EXPLAIN ANALYZE the result relation "
                         "read-only (no table write) to isolate compute vs write cost")
    a = ap.parse_args(argv)

    sql_path = Path(a.sql)
    if not sql_path.is_absolute():
        sql_path = (Path(__file__).resolve().parent / sql_path)
    if not sql_path.is_file():
        raise SystemExit(f"sql file not found: {sql_path}")
    prefix_sql = sql_path.read_text()

    src = db_path(a.task, a.sf, a.db)
    fp_pre = snapshot(guard_paths(src))  # for a visible before/after report
    runner = time_compute_only if a.compute_only else time_materialize
    runs = runner(
        prefix_sql, src, repeat=a.repeat, no_spill=not a.allow_spill,
        memory_limit=a.memory_limit, threads=a.threads)
    assert_unchanged(fp_pre, snapshot(guard_paths(src)), where=src.name)
    h = fp_pre.get(str(src), {}).get("sha256")
    print(f"[cache-guard] {src.name}: unchanged before/after"
          + (f" (sha256 {h[:12]}…)" if h else " (size+mtime)"))

    mode = "compute-only (EXPLAIN ANALYZE, no write)" if a.compute_only else "materialize"
    print(f"task={a.task} sf={a.sf} db={a.db} ({src.name})  sql={sql_path.name}  mode={mode}")
    secs = [r["seconds"] for r in runs]
    for i, r in enumerate(runs):
        tbls = ", ".join(f"{n}={rows}" for n, rows in r["tables"])
        print(f"  run {i}: {r['seconds']:.3f}s   tables: {tbls}")
    if len(secs) > 1:
        mean = sum(secs) / len(secs)
        print(f"  min={min(secs):.3f}s  mean={mean:.3f}s  max={max(secs):.3f}s")


if __name__ == "__main__":
    main()
