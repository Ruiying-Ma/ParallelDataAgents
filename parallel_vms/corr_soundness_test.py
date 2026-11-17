#!/usr/bin/env python3
"""Soundness check for wrap_pool_pertable sampling on correlated_pairs.

Runs the task's ground_truth.sql (planted Pearson + pair_rows over the single FK
join pos_transaction ⋈ client_profile) on three data sources and compares:
  1. pertable100k (no prefix sampling)
  2. pertable1m   (no prefix sampling)
  3. full sf100   (reference)

Also reports the two joined table sizes for context. Read-only connections; the
cache is never modified. Latency is warm (not cold-cache-controlled).
"""
import os
import re
import time
from pathlib import Path

import duckdb

CACHE_TASK = os.environ.get("CACHE_TASK", "correlated_pairs")
REPO = Path.home() / "ParallelAgents"
CACHE = Path.home() / "db_cache" / CACHE_TASK / "sf100"
SRC_100K = CACHE / "db.sample.pertable100k.rep0.duckdb"
SRC_1M = CACHE / "db.sample.pertable1m.duckdb"
SRC_FULL = CACHE / "db.duckdb"
GT_SQL_PATH = REPO / "tasks" / "correlated_pairs" / "ground_truth.sql"
MEM = "26GB"
THREADS = 4


def _config(con):
    con.execute(f"PRAGMA threads={THREADS}")
    con.execute(f"PRAGMA memory_limit='{MEM}'")
    con.execute("SET temp_directory='/tmp/duckdb_spill_corr'")
    con.execute("PRAGMA disable_progress_bar")


def _timed(con, sql):
    t0 = time.perf_counter()
    df = con.execute(sql).df()
    return df, time.perf_counter() - t0


def run_regime(label, src, gt_sql):
    print(f"\n\n########## {label} ##########", flush=True)
    if not Path(src).is_file():
        print(f"  [skip] source missing: {src}", flush=True)
        return
    con = duckdb.connect(str(src), read_only=True)
    _config(con)
    try:
        npt = con.execute("SELECT count(*) FROM pos_transaction").fetchone()[0]
        ncp = con.execute("SELECT count(*) FROM client_profile").fetchone()[0]
        print(f"[table sizes] pos_transaction={npt:,}  client_profile={ncp:,}", flush=True)
        df, t = _timed(con, gt_sql)
        print(f"\n--- ground_truth.sql (query {t:.2f}s) ---", flush=True)
        print(df.to_string(index=False), flush=True)
    except Exception as e:
        print(f"  [error] {type(e).__name__}: {e}", flush=True)
    finally:
        con.close()


def main():
    os.makedirs("/tmp/duckdb_spill_corr", exist_ok=True)
    gt_sql = re.sub(r"--[^\n]*", "", GT_SQL_PATH.read_text()).strip()
    print(f"duckdb {duckdb.__version__}; CACHE_TASK={CACHE_TASK} mem={MEM} threads={THREADS}", flush=True)
    print(f"ground_truth.sql: {GT_SQL_PATH}", flush=True)
    for p in (SRC_100K, SRC_1M, SRC_FULL):
        print(f"  src {'OK ' if Path(p).is_file() else 'MISSING'} {p}", flush=True)

    run_regime("REGIME 1: pertable100k, no prefix sampling", SRC_100K, gt_sql)
    run_regime("REGIME 2: pertable1m,  no prefix sampling", SRC_1M, gt_sql)
    run_regime("REGIME 3: FULL sf100 (reference)", SRC_FULL, gt_sql)
    print("\n\n===== DONE =====", flush=True)


if __name__ == "__main__":
    main()
