"""Worker-side: stage a duckloop project for ONE task and run its snippets cold.

Assembles the duckloop/ package (base + variant overlay) from the worker's repo,
stages the sample(s) + full db, then runs each snippet in a FRESH cold-cache
subprocess via _run_one.py. Collects per-snippet stdout log + per-pass summary.

Run ON the worker. Example:
    python _stage_and_run.py --repo ~/ParallelAgents --cache ~/db_cache/fd_hard/sf100 \
        --variant wrap_pool --workdir /tmp/ce/fd_hard --out /tmp/ce/fd_hard/results \
        --snippets /tmp/ce/fd_hard/snips/*.py
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

DROP_CACHE = "sync; sudo sh -c 'echo 3 > /proc/sys/vm/drop_caches'"


def place_duckloop(duckloop_src, workdir):
    """Copy the prebuilt duckloop/ package (assembled with cost_estimate, no
    _plan_cost.py) into the work dir."""
    dst = Path(workdir) / "duckloop"
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(duckloop_src, dst)
    return dst


def stage_ratio_samples(cache, workdir):
    """Copy the cached ratio small+large samples (+sizes sidecars) to a WRITABLE
    work/.sample/ (wrap_pool opens the sample read-write). Returns (small,large)."""
    sdir = Path(workdir) / ".sample"
    sdir.mkdir(parents=True, exist_ok=True)
    small = sorted(glob.glob(str(Path(cache) / "db.sample.duckdb__r*")))
    small = [p for p in small if not p.endswith(".sizes.json")]
    large = sorted(glob.glob(str(Path(cache) / "db.sample.large.duckdb__r*")))
    large = [p for p in large if not p.endswith(".sizes.json")]
    if not small:
        raise SystemExit(f"no cached small sample in {cache}")
    out_small = sdir / "db.sample.duckdb"
    shutil.copy2(small[0], out_small)
    if os.path.exists(small[0] + ".sizes.json"):
        shutil.copy2(small[0] + ".sizes.json", str(out_small) + ".sizes.json")
    out_large = None
    if large:
        out_large = sdir / "db.sample.large.duckdb"
        shutil.copy2(large[0], out_large)
        if os.path.exists(large[0] + ".sizes.json"):
            shutil.copy2(large[0] + ".sizes.json", str(out_large) + ".sizes.json")
    return out_small, out_large


def stage_pertable_samples(cache, workdir):
    """Copy the cached pertable PRIMARY samples (S1=pertable100k.rep0,
    L1=pertable1m) + sidecars to a writable work/.sample/. Replicas (stddev only)
    are skipped. Returns (small, large)."""
    sdir = Path(workdir) / ".sample"
    sdir.mkdir(parents=True, exist_ok=True)
    small = Path(cache) / "db.sample.pertable100k.rep0.duckdb"
    large = Path(cache) / "db.sample.pertable1m.duckdb"
    if not small.is_file():
        raise SystemExit(f"no pertable100k primary in {cache}")
    out_small = sdir / "db.sample.duckdb"
    shutil.copy2(small, out_small)
    if os.path.exists(str(small) + ".sizes.json"):
        shutil.copy2(str(small) + ".sizes.json", str(out_small) + ".sizes.json")
    out_large = None
    if large.is_file():
        out_large = sdir / "db.sample.large.duckdb"
        shutil.copy2(large, out_large)
        if os.path.exists(str(large) + ".sizes.json"):
            shutil.copy2(str(large) + ".sizes.json", str(out_large) + ".sizes.json")
    return out_small, out_large


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duckloop-src", required=True,
                    help="prebuilt duckloop/ package (with cost_estimate)")
    ap.add_argument("--cache", required=True)
    ap.add_argument("--variant", required=True)
    ap.add_argument("--workdir", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--snippets", nargs="*", default=[])
    ap.add_argument("--no-cold", action="store_true")
    ap.add_argument("--stage-only", action="store_true",
                    help="stage duckloop+samples+db, print env, do NOT run snippets")
    args = ap.parse_args()

    workdir = os.path.abspath(args.workdir)
    Path(workdir).mkdir(parents=True, exist_ok=True)
    Path(args.out).mkdir(parents=True, exist_ok=True)

    if args.variant not in ("wrap_pool", "wrap_pool_pertable"):
        raise SystemExit(f"variant {args.variant} not yet supported here")

    place_duckloop(os.path.expanduser(args.duckloop_src), workdir)

    # full db (read-only) as db.duckdb in the work cwd; snippet connects to it
    full = Path(args.cache) / "db.duckdb"
    link = Path(workdir) / "db.duckdb"
    if link.exists() or link.is_symlink():
        link.unlink()
    link.symlink_to(full)

    env = dict(os.environ)
    env["PYTHONPATH"] = workdir + ":" + env.get("PYTHONPATH", "")
    if args.variant == "wrap_pool":
        small, large = stage_ratio_samples(args.cache, workdir)
    else:  # wrap_pool_pertable
        small, large = stage_pertable_samples(args.cache, workdir)
    env["DUCKLOOP_SAMPLE_DB"] = str(small)
    if large:
        env["DUCKLOOP_SAMPLE_DB_LARGE"] = str(large)

    if args.stage_only:
        # emit the env the per-snippet runner needs (parsed by run_all.py)
        print(f"WORKDIR={workdir}")
        print(f"PYTHONPATH={workdir}")
        print(f"SAMPLE_DB={small}")
        print(f"SAMPLE_DB_LARGE={large or ''}")
        print("STAGED_OK")
        return

    runner = str(Path(__file__).parent / "_run_one.py")
    results = {}
    for snip in args.snippets:
        name = Path(snip).stem
        log = Path(args.out) / f"{name}.log"
        summ = Path(args.out) / f"{name}.summary.json"
        events = Path(workdir) / f"{name}.events.jsonl"
        if not args.no_cold:
            subprocess.run(DROP_CACHE, shell=True)
        with open(log, "w") as lf:
            subprocess.run(
                [sys.executable, runner, "--snippet", os.path.abspath(snip),
                 "--events", str(events), "--summary", str(summ),
                 "--yes", "6", "--memory", "24GB", "--threads", "4"],
                cwd=workdir, env=env, stdout=lf, stderr=subprocess.STDOUT)
        try:
            results[name] = json.load(open(summ))
        except Exception as e:
            results[name] = {"error": f"no summary: {e}"}
        passes = results[name].get("calls") if isinstance(results[name], dict) else None
        print(f"[{name}] {'OK' if passes else 'NO PASSES'}  "
              f"calls={len(passes) if passes else 0}")
    json.dump(results, open(Path(args.out) / "all.json", "w"), indent=2)
    print(f"wrote {Path(args.out) / 'all.json'}")


if __name__ == "__main__":
    main()
