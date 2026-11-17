"""Test the PRODUCTION wrap_pool helpers on the captured #70 workload — small
sample pass ONLY.

Runs the exact wrap_pool code path used by con.loop's small pass:
    _build_mem  ->  _materialize_pool  ->  _run_pool (first batch, then the rest)

and reports the overall time broken into (mem setup | materialization | loop),
while surfacing the tool's OWN printed log (the "Materializing prefix ..." line
and the done/elapsed/avg/q/ETA table _run_pool prints).

Sample: an hr small sample DB (the sf100 small sample is not on this machine, so
we substitute the hr sf10 small sample — same schema/tables; absolute timings
differ from the sf100 bench but the code path and log are identical).
"""
from __future__ import annotations
import importlib.util, sys, time, types
from pathlib import Path
import duckdb
import common

SAMPLE = sys.argv[1] if len(sys.argv) > 1 else common.SAMPLE_DB

ROOT = Path.home() / "ParallelAgents"
WP   = ROOT / "duckloop_variants/loop_sample_db/wrap_pool"
WRAP = ROOT / "duckloop_variants/loop_sample_db/wrap"
BASE = ROOT / "duckloop"


def load_wrap_pool():
    """Load the wrap_pool _sample under a package whose __path__ mirrors the
    assembled runtime: wrap_pool overlay -> wrap -> base duckloop."""
    pkg = types.ModuleType("wpx"); pkg.__path__ = [str(WP), str(WRAP), str(BASE)]
    sys.modules["wpx"] = pkg
    mods = {}
    for name in ["_util", "_log", "_render", "_chunker", "_materialize",
                 "_plan_cost", "_loop", "_sample"]:
        f = next((d / f"{name}.py" for d in (WP, WRAP, BASE)
                  if (d / f"{name}.py").exists()), None)
        if f is None:
            continue
        spec = importlib.util.spec_from_file_location(f"wpx.{name}", str(f))
        m = importlib.util.module_from_spec(spec); sys.modules[f"wpx.{name}"] = m
        spec.loader.exec_module(m); mods[name] = m
    return mods


def main():
    mods = load_wrap_pool()
    S, CH = mods["_sample"], mods["_chunker"]

    prefix, parts, meta = common.load_captured()
    chunks = CH.make_chunks(parts)
    indexed = S._index_chunks(chunks)
    n = len(parts)
    print(f"[wrap_pool small-pass test] sample={SAMPLE}")
    print(f"  workload: {n} parts -> {len(chunks)} chunks of {common.BATCH_SIZE} "
          f"| threads={common.THREADS} memory_limit={common.MEMORY_LIMIT}\n")

    # small-sample connection (mirrors the runtime's `conn`): configured so
    # _build_mem reads the same threads/memory_limit off it.
    conn = duckdb.connect(SAMPLE, read_only=True, config={
        "threads": common.THREADS, "memory_limit": common.MEMORY_LIMIT})
    sample_path = S._database_path(conn)

    print("----- tool log (begins) -------------------------------------------")
    # ---- phase 1: build the :memory: mem (attach + pass-through views) ----
    t0 = time.perf_counter()
    mem = S._build_mem(conn, sample_path)
    mem_setup = time.perf_counter() - t0

    # ---- phase 2: materialize the prefix terminal CTE as a regular table ----
    eff, mat = S._materialize_pool(mem, prefix, where="estimation")

    # ---- phase 3: the sweep — first batch, then the rest (as run_passes does)
    print("\nEstimating the sweep on a sample...", flush=True)
    t_loop = time.perf_counter()
    combined, ran, elapsed, per_q = S._run_pool(
        mem, eff, indexed[:1], [], total_queries=n, logger=None, kind="sample")
    rest = indexed[1:]
    if rest:
        df_rest, ran, elapsed, per_q_rest = S._run_pool(
            mem, eff, rest, [], total_queries=n, logger=None, kind="sample",
            start_ran=ran, start_elapsed=elapsed, batch_index_offset=1)
    loop = time.perf_counter() - t_loop
    print("----- tool log (ends) ---------------------------------------------\n")

    overall = mem_setup + mat + loop
    print("===== timing breakdown (small sample pass) =====")
    print(f"  mem setup (attach + views)   : {mem_setup:8.3f} s")
    print(f"  prefix materialization       : {mat:8.3f} s")
    print(f"  loop (all {n} parts, pool)   : {loop:8.3f} s")
    print(f"  {'-'*40}")
    print(f"  OVERALL                      : {overall:8.3f} s")
    print(f"\n  rows returned: {0 if combined is None else len(combined)} | "
          f"per-query timings collected: {ran}")

    import json
    out = {
        "setting": "wrap_pool (production _build_mem/_materialize_pool/_run_pool)",
        "memory_limit": common.MEMORY_LIMIT, "threads": common.THREADS,
        "workers": S._POOL_WORKERS, "n_parts": n,
        "mem_setup_seconds": round(mem_setup, 4),
        "materialize_seconds": round(mat, 4),
        "loop_seconds": round(loop, 4),
        "total_seconds": round(overall, 4),
    }
    (common.HERE / "results" / "wrap_pool.json").write_text(json.dumps(out, indent=2))
    print("[wrap_pool] summary -> results/wrap_pool.json")
    mem.close(); conn.close()


if __name__ == "__main__":
    main()
