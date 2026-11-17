#!/usr/bin/env python3
"""Build + cache the view_reverse_engineering sf100 FULL DB.

full DB = base_sf100.duckdb  +  the materialized ``sales_profile`` table
(exactly what tasks/view_reverse_engineering/run.py materializes at setup).

Cached to  ~/db_cache/view_reverse_engineering/sf100/db.duckdb  (read-only 0444),
so build_pertable_sample.py (which reads common.db_path(task, sf, "full")) and
future trials reuse it instead of rebuilding.

Safety / idempotency:
  * skips if the cached db.duckdb already exists (never overwrites);
  * base_sf100 is only READ (copied); stat-fingerprinted before/after -> abort if
    it changed;
  * the copy is materialized in a ``db.duckdb.build`` temp in the cache dir and
    atomically os.replace()d into place (no half-written cache file).
"""
from __future__ import annotations

import os
import re
import shutil
import sys
import time
from pathlib import Path

import duckdb

REPO = Path("/home/ruiying021120/ParallelAgents")
sys.path.insert(0, str(REPO / "tasks"))
import _db_cache  # noqa: E402

TASK = "view_reverse_engineering"
SF = "100"
MEM = os.environ.get("BUILD_MEM", "24GB")
THREADS = int(os.environ.get("BUILD_THREADS", "8"))


def main() -> None:
    base = REPO / "tpcds" / "databases" / f"base_sf{SF}.duckdb"
    if not base.is_file():
        sys.exit(f"[full][abort] base DB not found: {base}")

    dst = _db_cache.full_db_path(TASK, SF)
    if dst.is_file():
        print(f"[full] already cached (skip): {dst}")
        return

    run_txt = (REPO / "tasks" / TASK / "run.py").read_text()
    view_sql = re.search(r'VIEW_SQL = """(.*?)""".strip\(\)', run_txt, re.S).group(1).strip()
    target = re.search(r'TARGET_TABLE = "(.*?)"', run_txt).group(1)

    cdir = _db_cache.cache_dir(TASK, SF)
    cdir.mkdir(parents=True, exist_ok=True)
    build = cdir / "db.duckdb.build"
    if build.exists():
        build.unlink()

    st0 = base.stat()
    print(f"[full] copy {base.name} ({st0.st_size/1e9:.1f} GB) -> {build.name}")
    t = time.time()
    shutil.copy2(str(base), str(build))
    print(f"[full] copied in {time.time()-t:.0f}s")

    con = duckdb.connect(str(build))
    try:
        con.execute(f"PRAGMA memory_limit='{MEM}'")
        con.execute(f"PRAGMA threads={THREADS}")
        print(f"[full] CREATE TABLE {target} AS <VIEW_SQL> ...")
        t = time.time()
        con.execute(f"CREATE TABLE {target} AS {view_sql}")
        n_rows = con.execute(f"SELECT COUNT(*) FROM {target}").fetchone()[0]
        leaked = con.execute(
            "SELECT COUNT(*) FROM duckdb_views() WHERE view_name = ?", [target]
        ).fetchone()[0]
        assert leaked == 0, f"{target} leaked as a VIEW"
        print(f"[full] {target}: {n_rows} rows (materialized in {time.time()-t:.0f}s)")
    finally:
        con.close()

    st1 = base.stat()
    if (st0.st_size, st0.st_mtime) != (st1.st_size, st1.st_mtime):
        build.unlink()
        sys.exit("[full][abort] base_sf100 changed during build (fingerprint mismatch)")

    os.replace(str(build), str(dst))
    try:
        os.chmod(str(dst), 0o444)
    except OSError:
        pass
    print(f"[full] cached -> {dst}  ({dst.stat().st_size/1e9:.1f} GB, read-only)")


if __name__ == "__main__":
    main()
