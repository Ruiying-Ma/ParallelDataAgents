#!/usr/bin/env python3
"""Build + cache the FULL gender_spending_pattern DB for a given scale factor,
replicating tasks/gender_spending_pattern/run.py EXACTLY (base_sf<sf> + the
deterministic XOR net_paid synthesis), then store it at
``~/db_cache/gender_spending_pattern/sf<sf>/db.duckdb`` via the same _db_cache
helper the task uses — the same layout as the sf100 cache (no small/large samples).

Safety:
  * NEVER modifies the base_sf<sf>.duckdb file (it is copied first).
  * NEVER overwrites an already-cached full DB — if one exists, it exits without
    touching it (ask before rebuilding a cache).

    python build_full_gsp.py --sf 10
"""
from __future__ import annotations

import argparse
import importlib.util
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "tasks"))  # for `import _db_cache` and gsp's `from runner import ...`


def _load(task: str, module: str):
    path = REPO / "tasks" / task / f"{module}.py"
    spec = importlib.util.spec_from_file_location(f"{task}_{module}", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", default="gender_spending_pattern")
    ap.add_argument("--sf", required=True)
    a = ap.parse_args(argv)

    import duckdb  # noqa: F401  (used via taskrun)
    import _db_cache

    if _db_cache.cached_full_db(a.task, a.sf):
        print(f"[build] full DB already cached — NOT overwriting: "
              f"{_db_cache.full_db_path(a.task, a.sf)}")
        return

    base = REPO / "tpcds" / "databases" / f"base_sf{a.sf}.duckdb"
    if not base.is_file():
        sys.exit(f"[build] base DB not found: {base}")

    taskrun = _load(a.task, "run")
    import duckdb
    t0 = time.time()
    with tempfile.TemporaryDirectory() as td:
        dst = Path(td) / "db.duckdb"
        print(f"[build] copy {base.name} -> temp; applying XOR net_paid synthesis ...")
        shutil.copy2(str(base), str(dst))
        os.chmod(str(dst), 0o644)  # base is 0444; the working copy must be writable
        con = duckdb.connect(str(dst))
        con.execute(taskrun.ITEM_BINARY_SQL)
        taskrun._build_all_sales(con)
        stats, T = taskrun._compute_stats(con)
        taskrun._apply_synthesis(con, stats, T)
        con.close()
        print(f"[build] synthesis complete (T={T:,.0f})")
        _db_cache.save_full_db(a.task, a.sf, dst)
    print(f"[build] cached full DB -> {_db_cache.full_db_path(a.task, a.sf)}  "
          f"({time.time() - t0:.0f}s)")


if __name__ == "__main__":
    main()
