#!/usr/bin/env python3
"""Real wrap_pool_pertable layout via runner.setup_duckloop_variant (places the
cached pertable100k S1..S5 + pertable1m L1..L5 into work/.sample/ and wires the
replica env vars), then run a con.loop sweep and a con.execute under the wrapper
and print the output verbatim.

Runs ON a worker that holds the task's cache (full DB + pertable100k/1m samples
+ replicas). Task is TASK env (default trend_diagnosis — TPC-DS store_sales
schema, so the prefix/candidates below resolve). Never touches the cache except
via the harness's own place_pertable_* (read-only copies).
"""
import importlib.util
import os
import shutil
import subprocess
import sys
from pathlib import Path

REPO = Path("/home/ruiying021120/ParallelAgents")
sys.path.insert(0, str(REPO / "tasks"))
sys.path.insert(0, str(REPO))

import _db_cache  # noqa: E402

spec = importlib.util.spec_from_file_location("runner", REPO / "tasks" / "runner.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)

TASK = os.environ.get("TASK", "trend_diagnosis")

# One row per query (so top_k trimming + the top-1 stddev fire cleanly).
SWEEP = r'''import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=4)

candidates = ["i_category", "i_brand", "i_class", "d_year", "d_moy", "d_qoy", "d_dow"]

prefix = """
WITH base AS MATERIALIZED (
    SELECT ss.ss_quantity, ss.ss_sales_price, ss.ss_net_profit,
           i.i_category, i.i_brand, i.i_class,
           d.d_year, d.d_moy, d.d_qoy, d.d_dow
    FROM store_sales ss
    LEFT JOIN item i ON ss.ss_item_sk = i.i_item_sk
    LEFT JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
)
"""

con.loop(
    """
    SELECT '{candidate}'                       AS attr,
           COUNT(DISTINCT {candidate})         AS distinct_vals,
           AVG(ss_sales_price)                 AS avg_price,
           SUM(ss_net_profit)                  AS total_profit
    FROM base
    """,
    prefix=prefix,
    candidate=candidates,
    top_k=0.5,
    order_by=[("distinct_vals", "desc")],
)
'''

CHECK = r'''import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=4)
con.execute(
    "SELECT COUNT(*) AS n, AVG(ss_sales_price) AS avg_price, "
    "SUM(ss_net_profit) AS profit FROM store_sales"
).df()
'''


def main():
    folder = Path.home() / "wrap_pool_pertable_test" / TASK
    work = folder / "work"
    if folder.exists():
        shutil.rmtree(folder)
    work.mkdir(parents=True)

    full = _db_cache.full_db_path(TASK, "100")
    if not full.is_file():
        sys.exit(f"[abort] {TASK} full DB not cached: {full}")
    try:
        os.link(str(full), str(work / "db.duckdb"))
    except OSError:
        shutil.copy2(str(full), str(work / "db.duckdb"))
    (work / "task.md").write_text(f"# {TASK} wrap_pool_pertable test\n")

    print("========== setup_duckloop_variant (wrap_pool_pertable) ==========", flush=True)
    runner.setup_duckloop_variant(
        folder, "wrap_pool_pertable", sample_ratio=0.001, min_rows=1000,
        max_rows=50000, sf="100")

    env = {**os.environ, **runner.duckloop_agent_env(folder, "wrap_pool_pertable")}
    print("\n========== agent env (duckloop-related) ==========", flush=True)
    for k in sorted(env):
        if k.startswith("DUCKLOOP") or k == "PYTHONPATH":
            print(f"{k}={env[k]}", flush=True)
    sd = work / ".sample"
    print("\n.sample/ contents:", flush=True)
    for p in sorted(sd.glob("*.duckdb")):
        print(f"  {p.stat().st_size/1e6:8.1f} MB  {p.name}", flush=True)

    (work / "sweep_single.py").write_text(SWEEP)
    (work / "check_sql.py").write_text(CHECK)

    print("\n\n########## con.loop TEST (sweep_single.py) ##########", flush=True)
    # 'y' continue the estimation pass, then 'y' escalate to the larger sample.
    r1 = subprocess.run([sys.executable, "sweep_single.py"], cwd=work, env=env,
                        input="y\ny\n", capture_output=True, text=True)
    print("----- STDOUT -----\n" + r1.stdout, flush=True)
    if r1.stderr.strip():
        print("----- STDERR -----\n" + r1.stderr[-3000:], flush=True)
    print(f"----- exit={r1.returncode} -----", flush=True)

    print("\n\n########## con.execute TEST (check_sql.py) ##########", flush=True)
    # 'y' escalate small->large, then 'n' decline large->full.
    r2 = subprocess.run([sys.executable, "check_sql.py"], cwd=work, env=env,
                        input="y\nn\n", capture_output=True, text=True)
    print("----- STDOUT -----\n" + r2.stdout, flush=True)
    if r2.stderr.strip():
        print("----- STDERR -----\n" + r2.stderr[-3000:], flush=True)
    print(f"----- exit={r2.returncode} -----", flush=True)


if __name__ == "__main__":
    main()
