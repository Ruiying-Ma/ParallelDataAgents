#!/usr/bin/env python3
"""Prime ~/db_cache/<task>/sf<sf>/ so trials REUSE the full DB + samples instead
of rebuilding them (~1h on sf100) each run. Task-general.

Builds (idempotently):
  * db.duckdb                 = base_sf<sf> + the task's deterministic injection
                                (fd_hard: ss_visit_segment column; hr: labels table)
  * db.sample.duckdb          = small sample (default 0.001 / 1k / 50k)
  * db.sample.large.duckdb    = large sample (default 0.01 / 10k / 500k = 10x small)
plus each sample's .sizes.json sidecar and a manifest.

Usage:
  python prime_db_cache.py --task fd_hard --sf 100
  python prime_db_cache.py --task habitual_returner_discovery --sf 100
"""
from __future__ import annotations

import argparse
import importlib.util
import shutil
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent
sys.path.insert(0, str(REPO / "tasks"))
import _db_cache  # noqa: E402

# The full-DB "injection" entry point on each task's run.py (base + a single
# deterministic in-place injection).
_INJECT_FN = {
    "fd_hard": "_inject_visit_segment",
    "habitual_returner_discovery": "_inject_labels",
}

# Tasks whose full DB is a MULTI-step pipeline (not a single inject), exposed as
# a ``build_full_db(db_path)`` fn on run.py — e.g. correlated_pairs does
# drop-derived -> drop-cover -> inject -> de-identify.
_FULL_BUILD_FN = {
    "correlated_pairs": "build_full_db",
    "correlated_pairs_v1": "build_full_db",
    "correlated_pairs_v2": "build_full_db",
}


def _load(task: str, module: str):
    """Load tasks/<task>/<module>.py as a standalone module (no side effects)."""
    path = REPO / "tasks" / task / f"{module}.py"
    spec = importlib.util.spec_from_file_location(f"{task}_{module}", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def _parse_triple(s: str):
    r, mn, mx = s.split(",")
    return float(r), int(mn), int(mx)


def prime(task: str, sf: str, small, large) -> None:
    t0 = time.time()
    base = REPO / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not base.is_file():
        sys.exit(f"[prime] base DB not found: {base}")
    if task not in _INJECT_FN and task not in _FULL_BUILD_FN:
        sys.exit(f"[prime] no full-DB builder registered for task {task!r}")
    cdir = _db_cache.cache_dir(task, sf)
    cdir.mkdir(parents=True, exist_ok=True)

    taskrun = _load(task, "run")
    builder = _load(task, "_sample_db")
    # Full-DB build strategy: a MULTI-step pipeline (build_full_db) or a single
    # deterministic inject fn.
    if task in _FULL_BUILD_FN:
        full_build = getattr(taskrun, _FULL_BUILD_FN[task]); inject = None
        how = _FULL_BUILD_FN[task]
    else:
        inject = getattr(taskrun, _INJECT_FN[task]); full_build = None
        how = _INJECT_FN[task]

    # 1) full DB = base + deterministic build/injection -> cached read-only
    if _db_cache.cached_full_db(task, sf):
        print(f"[prime] full DB already cached: {_db_cache.full_db_path(task, sf)}")
    else:
        tmp = cdir / "db.duckdb.build"
        if tmp.exists():
            tmp.unlink()
        print(f"[prime] copying {base.name} -> temp, building full DB ({how}) ...")
        shutil.copy2(str(base), str(tmp))
        if inject is not None:
            inject(tmp)
        else:
            full_build(tmp)
        _db_cache.save_full_db(task, sf, tmp)
        tmp.unlink()
        print(f"[prime] cached full DB -> {_db_cache.full_db_path(task, sf)}")

    full = str(_db_cache.full_db_path(task, sf))

    # 2) samples built FROM the cached (injected) full DB via the TASK's builder
    for out_name, (r, mn, mx) in (("db.sample.duckdb", small),
                                  ("db.sample.large.duckdb", large)):
        if _db_cache.cached_sample(task, sf, out_name, r, mn, mx):
            print(f"[prime] sample already cached: {out_name} (r={r}, min={mn}, max={mx})")
            continue
        print(f"[prime] building {out_name} (r={r}, min={mn}, max={mx}) ...")
        built = builder.build(full, sample_ratio=r, min_rows=mn, max_rows=mx)
        _db_cache.save_sample(task, sf, out_name, r, mn, mx, built)
        for p in (Path(built), Path(str(built) + ".sizes.json")):
            if p.exists():
                p.unlink()
        print(f"[prime] cached sample {out_name}")

    _db_cache.write_manifest(task, sf, {
        "task": task, "sf": sf,
        "small": {"ratio": small[0], "min_rows": small[1], "max_rows": small[2]},
        "large": {"ratio": large[0], "min_rows": large[1], "max_rows": large[2]},
        "note": f"full db.duckdb = base + {how} (deterministic)",
    })
    print(f"[prime] DONE in {time.time() - t0:.0f}s -> {cdir}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", default="fd_hard")
    ap.add_argument("--sf", required=True)
    ap.add_argument("--small", default="0.001,1000,50000", help="ratio,min,max")
    ap.add_argument("--large", default="0.01,10000,500000", help="ratio,min,max (10x small)")
    a = ap.parse_args()
    prime(a.task, a.sf, _parse_triple(a.small), _parse_triple(a.large))
