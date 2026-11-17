#!/usr/bin/env python3
"""Sample the terminal CTE (default: enriched) computed from the FULL database, as a
ONE-SHOT query (WITH ... SELECT * FROM enriched USING SAMPLE reservoir(N ROWS)), and
measure compute-only vs end-to-end, plus a no-sample baseline.

  * compute-only : EXPLAIN ANALYZE of the sampled query (compute CTE + sample, NO write)
  * end-to-end   : CREATE TABLE w.samp AS <sampled query> (writes sample to a temp db)
  * baseline     : EXPLAIN ANALYZE of the UN-sampled terminal CTE

Derived: (1) sampling compute increase = co - baseline ; (2) write overhead = e2e - co.

COLD BY DEFAULT: every timed run drops the OS page cache first AND runs in a FRESH process
(so DuckDB's own buffer pool is cold too) -> all runs uniformly cold, removing the
cache-warming asymmetry. Pass --warm to reuse one process without dropping caches.

Safety: the cached full DB is opened READ-ONLY (never modified — fingerprint-verified
before/after); the sample is written to a disposable attached temp DB.

    python sample_write.py --task gender_spending_pattern --sql gender_spending_pattern/enriched.sql --sf 100 --repeat 1
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import common


def _mean(xs):
    return sum(xs) / len(xs)


def _pragmas(conn, mem, threads, no_spill):
    if mem:
        conn.execute(f"PRAGMA memory_limit='{mem}'")
    if threads:
        conn.execute(f"PRAGMA threads={int(threads)}")
    if no_spill:
        try:
            conn.execute("SET max_temp_directory_size='0B'")
        except Exception:
            pass


def _build_query(prefix, cte, target):
    """target<=0 -> baseline (no sample); else reservoir(target ROWS)."""
    if target and target > 0:
        return f"{prefix}\nSELECT * FROM {cte} USING SAMPLE reservoir({target} ROWS)"
    return f"{prefix}\nSELECT * FROM {cte}"


def drop_caches():
    subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null",
                   shell=True, check=False)


# ── single measurement (run in a FRESH process via --one) ─────────────────────
def run_one(src, prefix, cte, target, mode, mem, threads, no_spill):
    """Run ONE measurement in this (fresh) process. mode: 'co' | 'e2e'.
    Prints 'RESULT <seconds> <rows> <mb>'."""
    import duckdb
    query = _build_query(prefix, cte, target)
    if mode == "co":
        conn = duckdb.connect(str(src), read_only=True)
        _pragmas(conn, mem, threads, no_spill)
        t = time.perf_counter()
        conn.execute("EXPLAIN ANALYZE " + query).fetchall()
        secs = time.perf_counter() - t
        conn.close()
        return secs, 0, 0.0
    # e2e: read-only cache primary + attached writable temp db
    with tempfile.TemporaryDirectory() as td:
        out = os.path.join(td, "out.duckdb")
        conn = duckdb.connect(str(src), read_only=True)
        _pragmas(conn, mem, threads, no_spill)
        conn.execute(f"ATTACH '{out}' AS w (READ_WRITE)")
        t = time.perf_counter()
        conn.execute("CREATE TABLE w.samp AS " + query)
        secs = time.perf_counter() - t
        rows = conn.execute("SELECT count(*) FROM w.samp").fetchone()[0]
        conn.execute("CHECKPOINT w")
        mb = os.path.getsize(out) / 1e6
        conn.close()
        return secs, rows, mb


def _measure(a, src, prefix, target, mode):
    """One (target, mode) measurement, `a.repeat` times. Cold: drop caches + fresh
    subprocess per rep. Warm: in-process. Returns (mean_secs, rows, mb)."""
    secs, rows, mb = [], 0, 0.0
    for _ in range(a.repeat):
        if a.warm:
            s, r, m = run_one(src, prefix, a.cte, target, mode,
                              a.memory_limit, a.threads, not a.allow_spill)
        else:
            drop_caches()
            cmd = [sys.executable, __file__, "--one", "--one-mode", mode,
                   "--one-target", str(target), "--task", a.task, "--sql", a.sql,
                   "--cte", a.cte, "--sf", a.sf, "--memory-limit", a.memory_limit,
                   "--threads", str(a.threads)]
            if a.allow_spill:
                cmd.append("--allow-spill")
            out = subprocess.run(cmd, capture_output=True, text=True)
            line = [l for l in out.stdout.splitlines() if l.startswith("RESULT")]
            if not line:
                sys.exit(f"--one failed for target={target} mode={mode}:\n{out.stdout}\n{out.stderr}")
            _, sv, rv, mv = line[0].split()
            s, r, m = float(sv), int(rv), float(mv)
        secs.append(s)
        rows, mb = r, m
    return _mean(secs), rows, mb


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--task", default="gender_spending_pattern")
    ap.add_argument("--sql", required=True)
    ap.add_argument("--cte", default="enriched")
    ap.add_argument("--sf", default="100")
    ap.add_argument("--targets", default="10000,100000,1000000")
    ap.add_argument("--repeat", type=int, default=1)
    ap.add_argument("--memory-limit", default="8GB")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--allow-spill", action="store_true")
    ap.add_argument("--warm", action="store_true",
                    help="do NOT drop caches / reuse process (default: cold, drop caches)")
    # internal single-measurement mode
    ap.add_argument("--one", action="store_true", help=argparse.SUPPRESS)
    ap.add_argument("--one-mode", choices=("co", "e2e"), help=argparse.SUPPRESS)
    ap.add_argument("--one-target", type=int, default=0, help=argparse.SUPPRESS)
    a = ap.parse_args(argv)

    sql_path = Path(a.sql)
    if not sql_path.is_absolute():
        sql_path = Path(__file__).resolve().parent / sql_path
    prefix = sql_path.read_text().rstrip().rstrip(";")
    src = common.db_path(a.task, a.sf, "full")
    if not src.is_file():
        raise SystemExit(f"full DB not found: {src}")

    # single-measurement subprocess
    if a.one:
        secs, rows, mb = run_one(src, prefix, a.cte, a.one_target, a.one_mode,
                                 a.memory_limit, a.threads, not a.allow_spill)
        print(f"RESULT {secs:.4f} {rows} {mb:.4f}")
        return

    # orchestrator
    targets = [int(x) for x in a.targets.split(",")]
    guarded = common.guard_paths(src)
    fp_before = common.snapshot(guarded)

    base, _, _ = _measure(a, src, prefix, 0, "co")
    rows = []
    for N in targets:
        co, _, _ = _measure(a, src, prefix, N, "co")
        e2e, n_rows, mb = _measure(a, src, prefix, N, "e2e")
        rows.append((N, co, e2e, n_rows, mb))

    common.assert_unchanged(fp_before, common.snapshot(guarded), where=src.name)

    cold = "warm (no cache drop)" if a.warm else "COLD (drop caches + fresh process per run)"
    print(f"[cache-guard] {src.name}: unchanged before/after")
    print(f"task={a.task} sf={a.sf} db=full ({src.name})  cte={a.cte}  repeat={a.repeat}  "
          f"mem={a.memory_limit} threads={a.threads}  mode={cold}")
    print(f"no-sample compute-only baseline (mean): {base:.2f}s")
    print(f"  {'target':>8}  {'compute-only':>12}  {'end-to-end':>10}  {'write=e2e-co':>12}  "
          f"{'samp=co-base':>12}  {'rows':>9}  {'MB':>7}")
    for N, co, e2e, n_rows, mb in rows:
        print(f"  {N:>8}  {co:>12.2f}  {e2e:>10.2f}  {e2e-co:>12.2f}  {co-base:>12.2f}  "
              f"{n_rows:>9}  {mb:>7.1f}")


if __name__ == "__main__":
    main()
