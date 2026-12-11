#!/usr/bin/env python3
"""Build N REPLICATE small samples for ONE task, using the task's OWN sampler
with the SAME params as the cached original small sample (which becomes rep0),
so a query can later be run over {original + reps} for variance.

Faithfulness
------------
Params (ratio/min/max) are PARSED from the cached original small-sample filename
``db.sample.duckdb__r<ratio>_min<min>_max<max>`` — the authoritative source — not
assumed. Each replicate is built by calling the task's own
``tasks/<task>/_sample_db.build(...)`` verbatim:

  * generic tasks (correlated_pairs, gender_spending_pattern[_3]) use DuckDB
    ``USING SAMPLE`` with NO ``REPEATABLE`` seed, so every build() draws an
    independent random sample -> 4 free replicates.
  * fd_hard (m1, join synopsis) is SEEDED: rep<i> is built with seed i (the
    primary uses seed 0), named ``<orig>.rep<i>.seed<i>``.
  * habitual_returner_discovery is DETERMINISTIC (hash-ordered customer pick keyed
    on ``seed``); we pass distinct seeds so the reps differ. It consumes ``seed``
    (positives) and ``seed+1`` (negatives), so seeds are spaced by 2: 2,4,6,8
    (the original cache used the default seed 0 -> 0/1).

Safety
------
The 29 GB cached full DB is only READ (attached READ_ONLY by the sampler); we
never pass it to build() directly — instead we symlink it into a scratch dir as
``db.duckdb`` so build() writes its ``db.sample.duckdb`` sibling into SCRATCH,
never the cache dir. The full DB is fingerprinted (size+mtime) before/after and
we abort if it changed. Replicates land in a NEW subfolder
``~/db_cache/<task>/sf<sf>/samples_var/`` — no existing cache file is touched.

Usage (on the worker that holds the task's full DB):
    python make_var_samples.py --task fd_hard --sf 100 --reps 4
"""
from __future__ import annotations

import argparse
import glob
import importlib.util
import json
import os
import re
import shutil
import sys
import time
from pathlib import Path

REPO = Path("/home/ruiying021120/ParallelAgents")
CACHE = Path.home() / "db_cache"
SCRATCH_ROOT = Path.home() / "var_samples_build"

# habitual is deterministic -> seed-varied reps (spaced by 2).
_HAB = "habitual_returner_discovery"
_HAB_SEEDS = {1: 2, 2: 4, 3: 6, 4: 8}
# fd_hard's m1 sampler (join synopsis) is seeded too: primary = seed 0, rep<i> = seed i.
_SEEDED = {"fd_hard": {1: 1, 2: 2, 3: 3, 4: 4},
           "fd_hard_a": {1: 1, 2: 2, 3: 3, 4: 4}, "fd_hard_b": {1: 1, 2: 2, 3: 3, 4: 4},
           "fd_hard_c": {1: 1, 2: 2, 3: 3, 4: 4},
           "habitual_returner_discovery_v2": {1: 1, 2: 2, 3: 3, 4: 4},
           "habitual_returner_discovery_v2_v1": {1: 1, 2: 2, 3: 3, 4: 4},
           "trend_diagnosis_v2": {1: 1, 2: 2, 3: 3, 4: 4},
           "trend_diagnosis_a": {1: 1, 2: 2, 3: 3, 4: 4},
           "trend_diagnosis_a_c": {1: 1, 2: 2, 3: 3, 4: 4}}


def load_builder(task: str):
    sys.path.insert(0, str(REPO / "tasks"))
    path = REPO / "tasks" / task / "_sample_db.py"
    spec = importlib.util.spec_from_file_location(f"{task}_var_sample_db", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


# Base filename per sample kind, and canonical sf100 params. SMALL is regime A
# (some workers also carry a regime-B drift orphan min100000_max1000000); LARGE is
# the harness 10x default. Prefer the canonical when more than one file exists.
_BASE_NAME = {"small": "db.sample.duckdb", "large": "db.sample.large.duckdb"}
_CANON = {
    ("small", "100"): (0.001, 1000, 50000),
    ("large", "100"): (0.01, 10000, 500000),
}


def _parse_name(name: str, base: str):
    m = re.match(re.escape(base) + r"__r([0-9.eE+-]+)_min(\d+)_max(\d+)$", name)
    if not m:
        return None
    return float(m.group(1)), int(m.group(2)), int(m.group(3))


def parse_orig_params(cdir: Path, sf: str, kind: str, want_n=None):
    """Return (ratio, min, max, orig_filename) for the cached ORIGINAL sample of
    ``kind`` (small: ``db.sample.duckdb__...``; large: ``db.sample.large.duckdb__...``;
    sidecars excluded). If more than one exists, prefer the canonical sf-scoped
    params; abort only if none match."""
    base = _BASE_NAME[kind]
    cands = [Path(p) for p in glob.glob(str(cdir / f"{base}__*"))
             if not p.endswith(".sizes.json")]
    parsed = [(p.name, _parse_name(p.name, base)) for p in cands]
    parsed = [(n, t) for (n, t) in parsed if t is not None]
    if not parsed:
        sys.exit(f"[abort] no parseable {kind} sample in {cdir}")
    if want_n is not None:  # explicit size (several sample sizes cached for this sf)
        for n, t in parsed:
            if t[1] == t[2] == want_n:
                return t[0], t[1], t[2], n
        sys.exit(f"[abort] no {kind} sample with min=max={want_n} in {cdir}")
    if len(parsed) == 1:
        n, t = parsed[0]
        return t[0], t[1], t[2], n
    canon = _CANON.get((kind, str(sf)))
    for n, t in parsed:
        if canon and t == canon:
            print(f"[note] multiple {kind} samples in {cdir.name}; "
                  f"using canonical {n} (ignoring "
                  + ", ".join(x for x, _ in parsed if x != n) + ")", flush=True)
            return t[0], t[1], t[2], n
    sys.exit(f"[abort] multiple {kind} samples in {cdir}, none match canonical "
             f"{canon}: " + ", ".join(n for n, _ in parsed))


def stat_fp(p: Path) -> dict:
    st = Path(p).stat()
    return {"size": st.st_size, "mtime_ns": st.st_mtime_ns}


def build_one(builder, task, full_db: Path, ratio, mn, mx, rep, seed):
    """Build one replicate in scratch; return (sample_path, sidecar_path)."""
    scratch = SCRATCH_ROOT / task / f"rep{rep}"
    if scratch.exists():
        shutil.rmtree(scratch)
    scratch.mkdir(parents=True)
    link = scratch / "db.duckdb"  # symlink -> real full DB; sampler writes sibling here
    os.symlink(str(full_db), str(link))

    kw = dict(sample_ratio=ratio, min_rows=mn, max_rows=mx)
    if seed is not None:
        kw["seed"] = seed
    built = Path(builder.build(str(link), **kw))
    sidecar = Path(str(built) + ".sizes.json")
    return built, sidecar, scratch


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", required=True)
    ap.add_argument("--sf", default="100")
    ap.add_argument("--reps", type=int, default=4)
    ap.add_argument("--sample", choices=["small", "large"], default="small",
                    help="which cached sample to replicate: 'small' "
                         "(db.sample.duckdb, default) or 'large' (db.sample.large.duckdb). "
                         "Large reps feed the larger-sample-pass stddev.")
    ap.add_argument("--hab-seeds", default=None,
                    help="comma-separated seeds for habitual reps (rep1..N), e.g. "
                         "10,12,14,16; default 2,4,6,8. Ignored for other tasks. "
                         "Use distinct seeds to make habitual reps differ across workers.")
    ap.add_argument("--n", type=int, default=None,
                    help="replicate the cached sample with min_rows = max_rows = N "
                         "(needed when several sample sizes exist for this sf)")
    a = ap.parse_args(argv)

    if a.hab_seeds:
        _sv = [int(s) for s in a.hab_seeds.split(",") if s.strip() != ""]
        hab_seeds = {i + 1: _sv[i] for i in range(len(_sv))}
    else:
        hab_seeds = dict(_HAB_SEEDS)

    cdir = CACHE / a.task / f"sf{a.sf}"
    full = cdir / "db.duckdb"
    if not full.is_file():
        sys.exit(f"[abort] full DB missing on this worker: {full}")

    ratio, mn, mx, orig_name = parse_orig_params(cdir, a.sf, a.sample, a.n)
    is_hab = a.task == _HAB
    print(f"[params] task={a.task} sf={a.sf} sample={a.sample} ratio={ratio} "
          f"min={mn} max={mx} reps={a.reps} deterministic={is_hab or a.task in _SEEDED} "
          f"(from {orig_name})", flush=True)

    outdir = cdir / "samples_var"
    outdir.mkdir(exist_ok=True)

    fp_before = stat_fp(full)
    builder = load_builder(a.task)

    manifest = {"task": a.task, "sf": a.sf, "ratio": ratio, "min_rows": mn,
                "max_rows": mx, "orig_small": orig_name, "reps": []}

    for rep in range(1, a.reps + 1):
        if is_hab and rep not in hab_seeds:
            sys.exit(f"[abort] no seed for habitual rep{rep}; pass --hab-seeds with "
                     f">= {a.reps} values (got {sorted(hab_seeds.values())})")
        if not is_hab and a.task in _SEEDED and rep not in _SEEDED[a.task]:
            sys.exit(f"[abort] no seed for {a.task} rep{rep}")
        seed = hab_seeds[rep] if is_hab else _SEEDED.get(a.task, {}).get(rep)
        suffix = f".rep{rep}" + (f".seed{seed}" if seed is not None else "")
        dst = outdir / (orig_name + suffix)
        dst_sc = Path(str(dst) + ".sizes.json")
        if dst.is_file():
            print(f"[skip] rep{rep} already exists: {dst.name}", flush=True)
            manifest["reps"].append({"rep": rep, "seed": seed, "file": dst.name,
                                     "rows": None, "skipped": True})
            continue

        t0 = time.time()
        print(f"[build] rep{rep}"
              + (f" seed={seed}" if seed is not None else "") + " ...", flush=True)
        built, sidecar, scratch = build_one(
            builder, a.task, full, ratio, mn, mx, rep, seed)

        # move sample (+ sidecar) into the cache subfolder under the rep name
        shutil.move(str(built), str(dst))
        if sidecar.is_file():
            shutil.move(str(sidecar), str(dst_sc))
        shutil.rmtree(scratch, ignore_errors=True)

        size_mb = dst.stat().st_size / 1e6
        dt = time.time() - t0
        print(f"[done] rep{rep} -> {dst.name}  ({size_mb:.1f} MB, {dt:.0f}s)", flush=True)
        manifest["reps"].append({"rep": rep, "seed": seed, "file": dst.name,
                                 "size_mb": round(size_mb, 1), "build_s": round(dt, 1)})

    # cache guard: full DB must be byte-identical (stat) before/after
    fp_after = stat_fp(full)
    if fp_before != fp_after:
        sys.exit(f"[cache-guard] ABORT — full DB changed during build: {full}\n"
                 f"  before={fp_before} after={fp_after}")
    print(f"[cache-guard] {full.name}: unchanged (size+mtime)", flush=True)

    (outdir / "manifest.json").write_text(json.dumps(manifest, indent=2))
    print(f"[VARSAMP DONE] {a.task}: {len([r for r in manifest['reps']])} reps in {outdir}",
          flush=True)
    print("[final listing]", flush=True)
    for p in sorted(outdir.glob(orig_name + ".rep*")):
        if not p.name.endswith(".sizes.json"):
            print(f"  {p.stat().st_size/1e6:8.1f} MB  {p.name}", flush=True)


if __name__ == "__main__":
    main()
