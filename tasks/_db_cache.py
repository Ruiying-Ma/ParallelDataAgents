"""Persistent per-worker cache of the full database + built sample databases,
so a trial can REUSE them instead of re-copying/injecting the base and
re-building the samples (~1h on sf100) on every fresh boot.

Layout (survives ``rm -rf ~/paragent_projects/*`` and reboots):

    ~/db_cache/<task>/sf<sf>/
        db.duckdb                                  full DB (base + injected FD)
        <out>__r<ratio>_min<min>_max<max>          a built sample (+ .sizes.json)
        manifest.json                              params + build time (informational)

The full DB is cached ONCE per (task, sf) — it is deterministic given the seeded
injection (see fd_hard run.py). Samples are cached per (out_name, ratio, min,
max), so changing sampling params transparently builds + caches a new entry
rather than reusing a stale one.
"""
from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

CACHE_ROOT = Path.home() / "db_cache"


def cache_dir(task: str, sf) -> Path:
    return CACHE_ROOT / str(task) / f"sf{sf}"


# ── full DB ──────────────────────────────────────────────────────────────────
def full_db_path(task: str, sf) -> Path:
    return cache_dir(task, sf) / "db.duckdb"


def cached_full_db(task: str, sf) -> Path | None:
    p = full_db_path(task, sf)
    return p if p.is_file() else None


def save_full_db(task: str, sf, built_db) -> Path:
    """Copy a freshly built (base+injected) full DB into the cache, read-only."""
    d = cache_dir(task, sf)
    d.mkdir(parents=True, exist_ok=True)
    dst = full_db_path(task, sf)
    tmp = dst.with_name(dst.name + ".building")
    shutil.copy2(str(built_db), str(tmp))
    os.replace(str(tmp), str(dst))
    try:
        os.chmod(str(dst), 0o444)  # read-only: safe to hardlink into projects
    except OSError:
        pass
    return dst


def place_full_db(task: str, sf, dst, writable: bool = False) -> bool:
    """Put the cached full DB at ``dst``. Returns True if a cached DB was placed.

    ``writable=False`` (default): instant hardlink to the read-only (444) cache —
    safe when the DB is only ever opened read-only (the wrap variant: the harness
    opens the full DB read-only; the agent uses the sample). ``writable=True``:
    a real 0644 COPY, so a caller that may open ``db.duckdb`` read-WRITE (the
    vanilla variant, where the agent connects to it directly) is not blocked by
    the read-only cache file."""
    src = cached_full_db(task, sf)
    if src is None:
        return False
    dst = Path(dst)
    if dst.exists():
        dst.unlink()
    if writable:
        shutil.copy2(str(src), str(dst))
        try:
            os.chmod(str(dst), 0o644)  # copy inherits 444 from the cache; make it writable
        except OSError:
            pass
        return True
    try:
        os.link(str(src), str(dst))  # hardlink — no data copy
    except OSError:
        shutil.copy2(str(src), str(dst))  # different filesystem: fall back
        try:
            os.chmod(str(dst), 0o644)
        except OSError:
            pass
    return True


# ── samples ──────────────────────────────────────────────────────────────────
def _sample_key(out_name: str, ratio, minr, maxr) -> str:
    # Normalize the ratio (``:.6g``) so float noise like 0.001*10 == 0.0100000..2
    # keys identically to an explicit 0.01.
    return f"{out_name}__r{float(ratio):.6g}_min{int(minr)}_max{int(maxr)}"


def sample_cache_path(task: str, sf, out_name: str, ratio, minr, maxr) -> Path:
    return cache_dir(task, sf) / _sample_key(out_name, ratio, minr, maxr)


def cached_sample(task: str, sf, out_name: str, ratio, minr, maxr) -> Path | None:
    p = sample_cache_path(task, sf, out_name, ratio, minr, maxr)
    return p if p.is_file() else None


def save_sample(task: str, sf, out_name: str, ratio, minr, maxr, built_sample) -> Path:
    """Copy a freshly built sample (+ its .sizes.json sidecar) into the cache."""
    d = cache_dir(task, sf)
    d.mkdir(parents=True, exist_ok=True)
    dst = sample_cache_path(task, sf, out_name, ratio, minr, maxr)
    shutil.copy2(str(built_sample), str(dst))
    sc = Path(str(built_sample) + ".sizes.json")
    if sc.is_file():
        shutil.copy2(str(sc), str(dst) + ".sizes.json")
    return dst


def place_sample(task: str, sf, out_name: str, ratio, minr, maxr, dst) -> bool:
    """Put the cached sample (+ sidecar) at ``dst`` (a writable copy). Returns
    True if a cached sample was placed, False if none cached."""
    src = cached_sample(task, sf, out_name, ratio, minr, maxr)
    if src is None:
        return False
    dst = Path(dst)
    if dst.exists():
        dst.unlink()
    shutil.copy2(str(src), str(dst))
    sc = Path(str(src) + ".sizes.json")
    if sc.is_file():
        shutil.copy2(str(sc), str(dst) + ".sizes.json")
    return True


# ── replicate small samples (variance / cross-sample stddev) ──────────────────
# Extra small samples built with the SAME method+params as the cached original
# small sample, differing only by the random draw (see parallel_vms/
# make_var_samples.py). Stored under ``samples_var/`` beside the keyed samples,
# named ``<sample_key>.rep<i>[.seed<n>]`` (+ optional ``.sizes.json``). Consumed
# by the wrap_pool stddev feature (DUCKLOOP_SAMPLE_DB_REPLICAS).
def samples_var_dir(task: str, sf) -> Path:
    return cache_dir(task, sf) / "samples_var"


def cached_replicas(task: str, sf, out_name: str, ratio, minr, maxr) -> list:
    """Cached replicate small samples matching (out_name, params), i.e.
    ``samples_var/<sample_key>.rep*`` (``.sizes.json`` sidecars excluded). Params
    must match so replicas are only used with the sample they replicate. Sorted;
    ``[]`` if none."""
    d = samples_var_dir(task, sf)
    if not d.is_dir():
        return []
    key = _sample_key(out_name, ratio, minr, maxr)
    return [p for p in sorted(d.glob(key + ".rep*"))
            if not p.name.endswith(".sizes.json") and p.is_file()]


def place_replicas(task: str, sf, out_name: str, ratio, minr, maxr, dst_dir,
                   dst_prefix: str = "db.sample.rep") -> list:
    """Copy each cached replicate sample for (out_name, params) into ``dst_dir`` as
    ``<dst_prefix><i>.duckdb`` (writable copies). Default prefix is the small-sample
    ``db.sample.rep``; pass ``db.sample.large.rep`` for the larger-sample replicas.
    Returns the list of placed destination paths (``[]`` if none cached)."""
    srcs = cached_replicas(task, sf, out_name, ratio, minr, maxr)
    dst_dir = Path(dst_dir)
    placed = []
    for i, src in enumerate(srcs, 1):
        dst = dst_dir / f"{dst_prefix}{i}.duckdb"
        if dst.exists():
            dst.unlink()
        shutil.copy2(str(src), str(dst))
        placed.append(dst)
    return placed


def write_manifest(task: str, sf, data: dict) -> None:
    d = cache_dir(task, sf)
    d.mkdir(parents=True, exist_ok=True)
    (d / "manifest.json").write_text(json.dumps(data, indent=2, sort_keys=True))
