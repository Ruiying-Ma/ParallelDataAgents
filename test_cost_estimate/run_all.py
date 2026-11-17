"""Run the snippet microbenchmark across all workers in parallel.

- 4 worker-groups run concurrently (threads): worker-4 correlated_pairs,
  worker-5 gender_spending_pattern, worker-6 gsp_hard, worker-1 fd_hard THEN
  habitual (sequential, shared worker).
- Within a worker: snippets run one at a time, each from a COLD OS page cache.
- Each snippet's verbatim <card>.log + <card>.summary.json is downloaded and
  placed next to its <card>.py immediately after it finishes.
- Snippets that already have a local <card>.log are SKIPPED.
- Each worker is stopped when its group finishes.

    python run_all.py [--only task1,task2] [--per-snippet-timeout 1800]
"""
from __future__ import annotations

import argparse
import concurrent.futures
import glob
import os
import re
from pathlib import Path

import run_task as RT  # reuse sh/ssh/scp/scp_from/ensure_started + config
import assemble_duckloop
import worker_config as C

HERE = RT.HERE
REPO = HERE.parent
REMOTE_PY = RT.REMOTE_PY
DROP = "sync; sudo sh -c 'echo 3 > /proc/sys/vm/drop_caches'"

# Optional filename tag so a re-run can be stored SEPARATELY from the old results
# (e.g. --tag v2 -> <card>.v2.log / <card>.v2.summary.json, leaving <card>.log
# untouched). Empty tag = original behavior.
TAG = ""


def _sfx():
    return f".{TAG}" if TAG else ""


def _log_path(p):
    return p.parent / (p.stem + _sfx() + ".log")


def _summary_path(p):
    return p.parent / (p.stem + _sfx() + ".summary.json")

GROUPS = {
    1: ["fd_hard", "habitual_returner_discovery"],
    4: ["correlated_pairs"],
    5: ["gender_spending_pattern"],
    6: ["gender_spending_pattern_hard"],
}


def task_snippets(task):
    return sorted(Path(p) for p in glob.glob(str(HERE / task / "*" / "*.py")))


def pending(task):
    return [p for p in task_snippets(task) if not _log_path(p).exists()]


def log(msg):
    print(msg, flush=True)


def run_task_on_worker(worker, task, per_snippet_timeout):
    cfg = C.TASKS[task]
    variant = cfg["variant"]
    cache = f"~/db_cache/{cfg['cache_task']}/sf100"
    snips = pending(task)
    total = len(task_snippets(task))
    if not snips:
        log(f"[{task}] all {total} already done — skip")
        return
    log(f"[{task}] {len(snips)}/{total} pending on {worker} ({variant})")

    pkg = HERE / "_pkg" / variant           # pre-assembled in main()
    rroot = f"/tmp/ce/{task}"
    RT.ssh(worker, f"rm -rf {rroot} /tmp/ce/pkg_{variant}; "
                   f"mkdir -p {rroot}/snips {rroot}/results /tmp/ce/pkg_{variant} /tmp/ce/bin")
    RT.scp(worker, str(pkg / "duckloop"), f"/tmp/ce/pkg_{variant}/", recurse=True)
    RT.scp(worker, str(HERE / "_stage_and_run.py"), "/tmp/ce/bin/")
    RT.scp(worker, str(HERE / "_run_one.py"), "/tmp/ce/bin/")
    snip_map = [(p, f"{p.parent.name}__{p.stem}") for p in snips]
    for p, stem in snip_map:
        RT.scp(worker, str(p), f"{rroot}/snips/{stem}.py")
    # ship each trial's agent-created sibling files (shopping_attributes.sql,
    # pattern.sql, sweep_*.py, result .csv dumps, ...) that some snippets open();
    # copied into work/ before each run. Skip the huge DB files.
    for trial in sorted({p.parent.name for p, _ in snip_map}):
        wsrc = REPO / "parallel_results" / task / "trials" / trial / "work"
        files = []
        for ext in ("*.sql", "*.py", "*.csv", "*.txt", "*.json"):
            files += glob.glob(str(wsrc / ext))
        files = [f for f in files if os.path.getsize(f) < 100 * 1024 * 1024]
        if files:
            RT.ssh(worker, f"mkdir -p {rroot}/sql/{trial}")
            for s in files:
                RT.scp(worker, s, f"{rroot}/sql/{trial}/")

    # stage once (duckloop + samples + db symlink); capture the env it prints
    r = RT.ssh(worker,
               f"export PATH=$(dirname {REMOTE_PY}):$PATH; {REMOTE_PY} "
               f"/tmp/ce/bin/_stage_and_run.py --duckloop-src /tmp/ce/pkg_{variant}/duckloop "
               f"--cache {cache} --variant {variant} --workdir {rroot}/work "
               f"--out {rroot}/results --stage-only", timeout=1800)
    if "STAGED_OK" not in (r.stdout or ""):
        log(f"[{task}] STAGE FAILED:\n{(r.stdout or '')[-800:]}\n{(r.stderr or '')[-800:]}")
        return
    env = dict(l.split("=", 1) for l in r.stdout.splitlines() if re.match(r"^[A-Z_]+=", l))
    wd = env["WORKDIR"]
    envx = f"PYTHONPATH={wd} DUCKLOOP_SAMPLE_DB={env['SAMPLE_DB']}"
    if env.get("SAMPLE_DB_LARGE"):
        envx += f" DUCKLOOP_SAMPLE_DB_LARGE={env['SAMPLE_DB_LARGE']}"

    for i, (p, stem) in enumerate(snip_map, 1):
        events = f"{wd}/{stem}.events.jsonl"
        summ = f"{rroot}/results/{stem}.summary.json"
        rlog = f"{rroot}/results/{stem}.log"
        trial = p.parent.name
        cmd = (f"cp {rroot}/sql/{trial}/* {wd}/ 2>/dev/null; "
               f"cd {wd}; {DROP} >/dev/null 2>&1; "
               f"export PATH=$(dirname {REMOTE_PY}):$PATH; {envx} "
               f"{REMOTE_PY} /tmp/ce/bin/_run_one.py --snippet {rroot}/snips/{stem}.py "
               f"--events {events} --summary {summ} --yes 6 --memory 24GB --threads 4 "
               f"> {rlog} 2>&1; echo RC_$?")
        RT.ssh(worker, cmd, timeout=per_snippet_timeout)
        # download this snippet's results NOW (don't wait for the rest)
        RT.scp_from(worker, rlog, str(_log_path(p)), timeout=300)
        RT.scp_from(worker, summ, str(_summary_path(p)), timeout=120)
        ok = _log_path(p).exists()
        log(f"[{task}] {i}/{len(snip_map)} {p.parent.name}/{p.stem}: "
            f"{'ok' if ok else 'NO LOG'}")
    log(f"[{task}] finished {len(snip_map)} snippets")


def run_group(worker_num, tasks, per_snippet_timeout):
    worker = C.WORKER[worker_num]
    try:
        RT.ensure_started(worker)
        for task in tasks:
            run_task_on_worker(worker, task, per_snippet_timeout)
    finally:
        RT.sh(RT.GC + ["instances", "stop", worker] + RT.COMMON, timeout=300)
        log(f"[worker-{worker_num}] stopped")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="", help="comma-separated task subset")
    ap.add_argument("--per-snippet-timeout", type=int, default=1800)
    ap.add_argument("--tag", default="", help="filename tag for a separate re-run "
                    "(e.g. v2 -> <card>.v2.log); empty = original filenames")
    args = ap.parse_args()
    global TAG
    TAG = args.tag
    only = set(args.only.split(",")) if args.only else None

    # pre-assemble both variants ONCE (threads must not race on the same dir)
    for v in ("wrap_pool", "wrap_pool_pertable"):
        assemble_duckloop.assemble(v, str(HERE / "_pkg" / v))

    groups = {wn: [t for t in ts if not only or t in only]
              for wn, ts in GROUPS.items()}
    groups = {wn: ts for wn, ts in groups.items() if ts}
    log(f"groups: {groups}")

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(groups)) as ex:
        futs = {ex.submit(run_group, wn, ts, args.per_snippet_timeout): wn
                for wn, ts in groups.items()}
        for f in concurrent.futures.as_completed(futs):
            try:
                f.result()
            except Exception as e:  # noqa: BLE001
                log(f"[worker-{futs[f]}] ERROR: {e!r}")
    log("ALL DONE")


if __name__ == "__main__":
    main()
