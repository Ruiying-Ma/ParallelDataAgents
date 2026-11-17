#!/usr/bin/env python3
"""Estimate — WITHOUT running on the full sf100 DB — whether materializing a CTE
prefix on the full database would spill to disk, using duckloop wrap_pool's own
plan-cost model (``wrap/_plan_cost.py``, the machinery behind wrap_pool's
``con.execute`` full-data estimate).

How it works (no full-data execution — EXPLAIN only, which just plans):
  * budget = memory_limit / threads  (wrap_pool's per-thread share; 8GB/8 = 1GB),
  * EXPLAIN the terminal query (WITH ... SELECT * FROM <last CTE>) on BOTH the
    sample and the full DB — cardinalities come from the planner, no data scan,
  * ``plan_cost`` flags any agg/join/sort whose working set exceeds the budget on
    the FULL plan  ->  that operator would spill.

Also reports the wrap_pool full-data TIME estimate tf = ts·Ef/Es, where ts is a
measured sample-side materialization time.

    python estimate_spill.py --task gender_spending_pattern \
        --sql gender_spending_pattern/all_sales.sql --sample small
"""
from __future__ import annotations

import argparse
import importlib.util
import sys
from pathlib import Path

import common  # sibling: db_path(), load_materialize(), time_materialize()

REPO = Path(__file__).resolve().parent.parent
_PLAN_COST_SRC = REPO / "duckloop_variants" / "loop_sample_db" / "wrap" / "_plan_cost.py"


def _load_readonly(path, name):
    """Import a module from a file path without writing any .pyc into its dir."""
    prev = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec = importlib.util.spec_from_file_location(name, path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.dont_write_bytecode = prev
    return mod


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--task", required=True)
    ap.add_argument("--sql", required=True)
    ap.add_argument("--sample", default="small", choices=("small", "large"),
                    help="which sample to base the estimate on (default: small)")
    ap.add_argument("--sf", default="100")
    ap.add_argument("--memory-limit", default="8GB")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--ts", type=float, default=None,
                    help="sample materialization seconds (default: measure 1 run)")
    a = ap.parse_args(argv)

    import duckdb
    pc = _load_readonly(_PLAN_COST_SRC, "_cte_plan_cost_src")
    mat = common.load_materialize()

    sql_path = Path(a.sql)
    if not sql_path.is_absolute():
        sql_path = Path(__file__).resolve().parent / sql_path
    prefix = sql_path.read_text()

    # Terminal query: materializing the prefix ends at its last CTE.
    term = mat.parse_cte_prefix(duckdb.connect(), prefix)
    if not term:
        raise SystemExit("could not parse a WITH-CTE prefix from the sql file")
    last = term[0]
    query = prefix.rstrip().rstrip(";") + f"\nSELECT * FROM {last}"

    sample_db = common.db_path(a.task, a.sf, a.sample)
    full_db = common.db_path(a.task, a.sf, "full")
    for p in (sample_db, full_db):
        if not p.is_file():
            raise SystemExit(f"missing DB: {p}")

    # ts: measured sample-side materialization time (only scales tf, not spill).
    ts = a.ts
    if ts is None:
        runs = common.time_materialize(
            prefix, sample_db, repeat=1,
            memory_limit=a.memory_limit, threads=a.threads)
        ts = runs[0]["seconds"]

    sizes = pc.load_sizes(sample_db)
    if not (sizes and sizes.get("full_ndv")):
        raise SystemExit(f"sidecar missing NDV: {sample_db}.sizes.json")

    # Cache guard: fingerprint sample + full DB BEFORE opening (even though we open
    # them read-only) and verify unchanged at the end. (time_materialize already
    # guards the sample during the ts measurement.)
    guarded = common.guard_paths(sample_db, full_db)
    fp_before = common.snapshot(guarded)

    sconn = duckdb.connect(str(sample_db), read_only=True)
    fconn = duckdb.connect(str(full_db), read_only=True)
    for c in (sconn, fconn):
        c.execute(f"PRAGMA memory_limit='{a.memory_limit}'")
        c.execute(f"PRAGMA threads={int(a.threads)}")
    budget = pc.effective_budget(sconn)

    # wrap_pool's full-data estimate (tf, spilled) ...
    tf, spilled = pc.estimate_exec_time(sconn, fconn, query, ts, sizes, budget)
    # ... plus the named operator classes that spill on the FULL plan.
    gcols = pc.group_columns(sconn, query)
    dcol = pc.distinct_agg_column(sconn, query)
    ndv_f = pc._flatten(sizes.get("full_ndv"))
    width = pc._flatten(sizes.get("width"))
    _ef, ef_ops = pc.plan_cost(pc.explain_tree(fconn, query), gcols, ndv_f, width,
                               dcol, ndv_f.get(dcol, 0) if dcol else 0, budget)

    sconn.close()
    fconn.close()
    # Cache guard: sample + full DB must be byte/stat-identical to before.
    common.assert_unchanged(fp_before, common.snapshot(guarded), where="spill estimate")
    fh = fp_before.get(str(sample_db), {}).get("sha256")
    print(f"[cache-guard] {sample_db.name} + {full_db.name}: unchanged before/after"
          + (f" (sample sha256 {fh[:12]}…, full size+mtime)" if fh else " (size+mtime)"))

    print(f"task={a.task} sf={a.sf}  sample={a.sample} ({sample_db.name})")
    print(f"budget = {a.memory_limit} / {a.threads} threads = {budget/1024**3:.3f} GiB per thread")
    print(f"sample materialize ts = {ts:.3f}s")
    print(f"estimated FULL spill : {'YES' if spilled else 'NO'}"
          + (f"  (operators: {sorted(ef_ops)})" if ef_ops else ""))
    if tf is not None:
        print(f"estimated FULL materialize time tf = {tf:.1f}s  (~{tf/60:.1f} min)")


if __name__ == "__main__":
    main()
