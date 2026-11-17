"""Assemble a duckloop/ package that uses the NEW cost_estimate estimator instead
of _plan_cost. Run on the orchestrator; the result is shipped to the worker.

Layout (wrap_pool): base _util/_log + wrap files (minus _plan_cost.py) + wrap_pool
overlay + the cost_estimate/ package. wrap_pool_pertable adds the pertable overlay.
The caller's ``_plan_cost`` references in _sample.py are renamed to ``cost_estimate``
(same 4-function API: load_sizes / effective_budget / estimate_exec_time /
estimate_loop_time), so NO _plan_cost.py is present.

Usage: python assemble_duckloop.py <variant> <dest_dir>
    variant in {wrap_pool, wrap_pool_pertable}
"""
from __future__ import annotations

import shutil
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
LSB = REPO / "duckloop_variants" / "loop_sample_db"
BASE = REPO / "duckloop"
WRAP = LSB / "wrap"
WRAP_POOL = LSB / "wrap_pool"
WRAP_POOL_PERTABLE = LSB / "wrap_pool_pertable"

# wrap files WITHOUT _plan_cost.py (we use cost_estimate instead)
WRAP_FILES = ("__init__.py", "_chunker.py", "_loop.py", "_materialize.py",
              "_render.py", "_sample.py")
WRAP_POOL_OVERLAY = ("_sample.py", "_loop.py", "_render.py", "__init__.py", "_stddev.py")
PERTABLE_OVERLAY = ("__init__.py", "_pertable.py", "_stddev.py")


def assemble(variant, dest):
    dst = Path(dest) / "duckloop"
    if dst.exists():
        shutil.rmtree(dst)
    dst.mkdir(parents=True)

    # base always-files not shipped by wrap: _util.py, _log.py
    for name in ("_util.py", "_log.py"):
        shutil.copy2(BASE / name, dst / name)
    # wrap overlay (no _plan_cost.py)
    for name in WRAP_FILES:
        shutil.copy2(WRAP / name, dst / name)
    # wrap_pool overlay
    for name in WRAP_POOL_OVERLAY:
        shutil.copy2(WRAP_POOL / name, dst / name)
    # pertable overlay
    if variant == "wrap_pool_pertable":
        for name in PERTABLE_OVERLAY:
            shutil.copy2(WRAP_POOL_PERTABLE / name, dst / name)

    # ship the NEW estimator package
    shutil.copytree(WRAP / "cost_estimate", dst / "cost_estimate",
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc",
                                                  "*.md", "plan_cost_spill_refinement.md"))

    # rewire the caller: _plan_cost -> cost_estimate (same API)
    sp = dst / "_sample.py"
    txt = sp.read_text().replace("_plan_cost", "cost_estimate")
    sp.write_text(txt)
    # NOTE: CTE materialization stays REGULAR CREATE TABLE (source behavior). A
    # TEMP-table variant was tried but is incompatible with con.loop's pool: the
    # pool runs each query on a separate conn.cursor(), and a per-connection TEMP
    # table is invisible to those cursors (Catalog Error).

    # sanity: no _plan_cost.py present, cost_estimate present
    assert not (dst / "_plan_cost.py").exists(), "should not ship _plan_cost.py"
    assert (dst / "cost_estimate" / "__init__.py").is_file(), "cost_estimate missing"
    return dst


if __name__ == "__main__":
    variant, dest = sys.argv[1], sys.argv[2]
    out = assemble(variant, dest)
    print(f"assembled {variant} -> {out}")
