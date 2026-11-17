"""Orchestrate the snippet microbenchmark for ONE task, end to end.

From the orchestrator VM: start the task's mapped worker, ship the assembled
duckloop package (cost_estimate wired, no _plan_cost) + snippets, run every
snippet cold (1 run/script), download the per-pass summaries + stdout logs, then
optionally stop the worker.

    python run_task.py <task> [--keep-worker] [--limit N]

Results land in test_cost_estimate/results/<task>/.
"""
from __future__ import annotations

import argparse
import glob
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import worker_config as C  # noqa: E402
import assemble_duckloop  # noqa: E402

GC = ["/snap/bin/gcloud", "compute"]
COMMON = [f"--zone={C.ZONE}", f"--project={C.PROJECT}"]
REMOTE_PY = "/home/ruiying021120/miniconda3/envs/paragent/bin/python"


class _R:
    def __init__(self, rc=124, out="", err="timeout"):
        self.returncode, self.stdout, self.stderr = rc, out, err


def sh(cmd, timeout=None, check=False):
    print("+", " ".join(cmd) if isinstance(cmd, list) else cmd, flush=True)
    try:
        return subprocess.run(cmd, timeout=timeout, text=True,
                              capture_output=True, check=check)
    except subprocess.TimeoutExpired:
        return _R()  # let callers retry (e.g. ssh readiness probe)


def ssh(worker, command, timeout=None):
    return sh(GC + ["ssh", worker] + COMMON + [f"--command={command}"], timeout=timeout)


def scp(worker, local, remote, recurse=False, timeout=600):
    args = GC + ["scp"] + (["--recurse"] if recurse else []) + \
        [local, f"{worker}:{remote}"] + COMMON
    return sh(args, timeout=timeout)


def scp_from(worker, remote, local, recurse=False, timeout=600):
    args = GC + ["scp"] + (["--recurse"] if recurse else []) + \
        [f"{worker}:{remote}", local] + COMMON
    return sh(args, timeout=timeout)


def ensure_started(worker):
    st = sh(GC + ["instances", "describe", worker] + COMMON +
            ["--format=value(status)"]).stdout.strip()
    if st != "RUNNING":
        sh(GC + ["instances", "start", worker] + COMMON, timeout=240)
    # wait for ssh
    for _ in range(20):
        if ssh(worker, "echo ok", timeout=40).stdout.strip() == "ok":
            return
    raise SystemExit(f"{worker} not reachable")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("task", choices=list(C.TASKS))
    ap.add_argument("--keep-worker", action="store_true")
    ap.add_argument("--limit", type=int, default=0, help="first N snippets only")
    args = ap.parse_args()

    cfg = C.TASKS[args.task]
    worker = C.WORKER[cfg["worker"]]
    variant = cfg["variant"]
    cache = f"~/db_cache/{cfg['cache_task']}/sf100"

    # local snippets for this task (the microbenchmark's extracted .py)
    snips = sorted(glob.glob(str(HERE / args.task / "*" / "*.py")))
    if args.limit:
        snips = snips[:args.limit]
    if not snips:
        raise SystemExit(f"no snippets under {HERE / args.task}")
    print(f"[{args.task}] worker={worker} variant={variant} snippets={len(snips)}")

    # assemble the duckloop package locally (cost_estimate, regular tables)
    pkg_dir = HERE / "_pkg" / variant
    assemble_duckloop.assemble(variant, str(pkg_dir))

    ensure_started(worker)
    rroot = f"/tmp/ce/{args.task}"
    ssh(worker, f"rm -rf {rroot} /tmp/ce/pkg_{variant}; "
                f"mkdir -p {rroot}/snips /tmp/ce/pkg_{variant} /tmp/ce/bin")
    scp(worker, str(pkg_dir / "duckloop"), f"/tmp/ce/pkg_{variant}/", recurse=True)
    scp(worker, str(HERE / "_stage_and_run.py"), "/tmp/ce/bin/")
    scp(worker, str(HERE / "_run_one.py"), "/tmp/ce/bin/")
    # unique remote stem per snippet: "<trial_dir>__<card>" (card numbers repeat
    # across a task's 3 trials, so the bare basename would collide).
    snip_map = [(Path(s), f"{Path(s).parent.name}__{Path(s).stem}") for s in snips]
    for local_py, stem in snip_map:
        scp(worker, str(local_py), f"{rroot}/snips/{stem}.py")

    remote_snips = " ".join(f"{rroot}/snips/{stem}.py" for _, stem in snip_map)
    cmd = (f"export PATH=$(dirname {REMOTE_PY}):$PATH; "
           f"{REMOTE_PY} /tmp/ce/bin/_stage_and_run.py "
           f"--duckloop-src /tmp/ce/pkg_{variant}/duckloop --cache {cache} "
           f"--variant {variant} --workdir {rroot}/work --out {rroot}/results "
           f"--snippets {remote_snips}")
    # long run (full-data passes); generous timeout
    r = ssh(worker, cmd, timeout=6 * 3600)
    print(r.stdout[-3000:])
    if r.returncode != 0:
        print("STDERR:", r.stderr[-2000:])

    # download the results dir, then place each verbatim log + summary NEXT TO the
    # source snippet .py (test_cost_estimate/<task>/<trial>/<card>.{log,summary.json})
    import shutil
    dl = HERE / "results" / (args.task + "_dl")
    if dl.exists():
        shutil.rmtree(dl)
    dl.parent.mkdir(parents=True, exist_ok=True)  # scp needs the local parent
    scp_from(worker, f"{rroot}/results", str(dl), recurse=True, timeout=900)
    # gcloud scp --recurse of "<rroot>/results" into a non-existent dl makes dl BE
    # that dir; if dl pre-existed it nests as dl/results. Handle both.
    src = dl / "results" if (dl / "results").is_dir() else dl
    placed = 0
    for local_py, stem in snip_map:
        card = local_py.stem
        for ext in ("log", "summary.json"):
            f = src / f"{stem}.{ext}"
            if f.exists():
                shutil.copy2(f, local_py.parent / f"{card}.{ext}")
                if ext == "log":
                    placed += 1
    print(f"[{args.task}] placed {placed}/{len(snip_map)} logs next to their .py")

    if not args.keep_worker:
        sh(GC + ["instances", "stop", worker] + COMMON, timeout=200)


if __name__ == "__main__":
    main()
