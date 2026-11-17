#!/usr/bin/env python3
"""Soundness check for the wrap_pool_pertable sampling techniques on the
gender_spending_pattern family (gsp / gsp_hard).

Uses the task's own ground_truth_metrics.sql (item_binary + all_sales + the diff
aggregation). For each regime: build all_sales (the prefix), show its size, then
compute the diff; optionally reservoir-sub-sample all_sales first (the
wrap_pool_pertable prefix-sampling technique).

Regimes:
  1. pertable100k, all_sales sub-sampled to 10k
  2. pertable1m,   all_sales sub-sampled to 100k
  3. pertable100k, no sub-sampling
  4. pertable1m,   no sub-sampling
  5. full sf100,   no sub-sampling (reference)

Env:
  METRIC_TASK  task whose ground_truth_metrics.sql to run (gender_spending_pattern
               or gender_spending_pattern_hard)
  CACHE_TASK   db_cache dir holding the full DB + pertable samples
               (gender_spending_pattern, or gender_spending_pattern_3 for gsp_hard)

Read-only connections + TEMP tables throughout (the cache is never modified).
Latency is warm (not cold-cache-controlled).
"""
import os
import re
import time
from pathlib import Path

import duckdb

METRIC_TASK = os.environ.get("METRIC_TASK", "gender_spending_pattern")
CACHE_TASK = os.environ.get("CACHE_TASK", "gender_spending_pattern")

REPO = Path.home() / "ParallelAgents"
CACHE = Path.home() / "db_cache" / CACHE_TASK / "sf100"
SRC_100K = CACHE / "db.sample.pertable100k.rep0.duckdb"
SRC_1M = CACHE / "db.sample.pertable1m.duckdb"
SRC_FULL = CACHE / "db.duckdb"
METRIC_SQL_PATH = REPO / "tasks" / METRIC_TASK / "ground_truth_metrics.sql"
SPILL = "/tmp/duckdb_spill_gsp"
MEM = "26GB"
THREADS = 4


def load_stmts():
    """Split ground_truth_metrics.sql into (item_binary, all_sales, diff)."""
    sql = METRIC_SQL_PATH.read_text()
    # Strip -- line comments FIRST: a header comment contains a ';'
    # ("...within a gender; avg_diff is in pp.") which would otherwise split wrong.
    sql = re.sub(r"--[^\n]*", "", sql)
    parts = [s.strip() for s in sql.split(";")
             if s.strip() and re.search(r"(?i)\b(create|with|select)\b", s)]
    if len(parts) != 3:
        raise SystemExit(f"expected 3 statements in {METRIC_SQL_PATH}, got {len(parts)}")
    return parts[0], parts[1], parts[2]  # item_binary, all_sales, diff


def _config(con):
    con.execute(f"PRAGMA threads={THREADS}")
    con.execute(f"PRAGMA memory_limit='{MEM}'")
    con.execute(f"SET temp_directory='{SPILL}'")
    con.execute("PRAGMA disable_progress_bar")


def _timed(con, sql, fetch=False):
    t0 = time.perf_counter()
    cur = con.execute(sql)
    df = cur.df() if fetch else None
    return df, time.perf_counter() - t0


def dist_sql(cols):
    gcols = ", ".join(cols)
    return f"""
  WITH dist AS (
    SELECT {gcols},
           100.0 * SUM(net_paid) FILTER (WHERE gender='F')
                 / (SELECT SUM(net_paid) FROM all_sales WHERE gender='F') AS F_pct,
           100.0 * SUM(net_paid) FILTER (WHERE gender='M')
                 / (SELECT SUM(net_paid) FROM all_sales WHERE gender='M') AS M_pct
    FROM all_sales GROUP BY {gcols}
  )
  SELECT *, ABS(F_pct - M_pct) AS diff FROM dist ORDER BY {gcols}
"""


def run_regime(label, src, subN, item_binary, all_sales, diff):
    print(f"\n\n########## {label} ##########", flush=True)
    if not Path(src).is_file():
        print(f"  [skip] source missing: {src}", flush=True)
        return
    con = duckdb.connect(str(src), read_only=True)
    _config(con)
    try:
        _, t_ib = _timed(con, item_binary)
        _, t_as = _timed(con, all_sales)
        n_full = con.execute("SELECT count(*) FROM all_sales").fetchone()[0]
        print(f"\n[all_sales] size={n_full:,} rows  "
              f"(item_binary {t_ib:.2f}s, all_sales {t_as:.2f}s)", flush=True)
        if subN is not None:
            _, t_sub = _timed(con, f"CREATE OR REPLACE TEMP TABLE all_sales AS "
                                   f"SELECT * FROM all_sales USING SAMPLE reservoir({int(subN)} ROWS)")
            n_sub = con.execute("SELECT count(*) FROM all_sales").fetchone()[0]
            print(f"    sub-sampled to {n_sub:,} rows (target {int(subN):,}; reservoir {t_sub:.2f}s)", flush=True)
        cols = [c for c in con.execute("SELECT * FROM all_sales LIMIT 0").df().columns
                if c not in ("gender", "net_paid")]
        ddf, t_d = _timed(con, dist_sql(cols), fetch=True)
        print(f"\n--- per-group distribution (query {t_d:.2f}s) ---", flush=True)
        print(ddf.to_string(index=False), flush=True)
        mdf, t_m = _timed(con, diff, fetch=True)
        print(f"\n--- DIFF metric (ground_truth_metrics.sql; query {t_m:.2f}s) ---", flush=True)
        print(mdf.to_string(index=False), flush=True)
    except Exception as e:
        print(f"  [error] {type(e).__name__}: {e}", flush=True)
    finally:
        con.close()


def main():
    os.makedirs(SPILL, exist_ok=True)
    print(f"duckdb {duckdb.__version__}; METRIC_TASK={METRIC_TASK} CACHE_TASK={CACHE_TASK} "
          f"mem={MEM} threads={THREADS}", flush=True)
    print(f"metric sql: {METRIC_SQL_PATH}", flush=True)
    for p in (SRC_100K, SRC_1M, SRC_FULL):
        print(f"  src {'OK ' if Path(p).is_file() else 'MISSING'} {p}", flush=True)
    item_binary, all_sales, diff = load_stmts()

    run_regime("REGIME 1: pertable100k, all_sales sub-sample 10k", SRC_100K, 10_000, item_binary, all_sales, diff)
    run_regime("REGIME 2: pertable1m,  all_sales sub-sample 100k", SRC_1M, 100_000, item_binary, all_sales, diff)
    run_regime("REGIME 3: pertable100k, NO sub-sampling", SRC_100K, None, item_binary, all_sales, diff)
    run_regime("REGIME 4: pertable1m,  NO sub-sampling", SRC_1M, None, item_binary, all_sales, diff)
    run_regime("REGIME 5: FULL sf100 (reference)", SRC_FULL, None, item_binary, all_sales, diff)
    print("\n\n===== DONE =====", flush=True)


if __name__ == "__main__":
    main()
