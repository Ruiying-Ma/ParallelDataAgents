#!/usr/bin/env python3
"""
Memory-monitoring wrapper around run_codex.py.

Runs ONE codex trial (run_codex.py) inside its own systemd --user *scope* so the
whole process tree (run_codex -> codex runtime -> bash -> duckdb) is accounted
in a single cgroup. The monitor samples the scope's ``memory.current`` and, if
it stays above the budget for a sustained window, SIGKILLs the entire tree via
``cgroup.kill`` (freeing RAM immediately — we are already near the ceiling) and
then archives the killed trial EXTERNALLY so it lands in tasks/<task>/trials/
just like a completed run.

Why a scope + cgroup.kill (validated on the target VMs):
  - ``systemd-run --user --scope --unit=<u>`` gives each trial a cgroup at
    /sys/fs/cgroup/user.slice/user-<uid>.slice/user@<uid>.service/app.slice/<u>.scope
  - ``memory.current`` there is the exact, race-free aggregate of the whole tree
    (no double-counting, includes descendants spawned mid-run).
  - ``cgroup.kill`` (write "1") SIGKILLs every proc in the group at once; with
    --collect the scope is auto-removed afterward.

Why the archive is done here (not in run_codex.py):
  run_codex.py writes raw_trace.jsonl / time.txt / the <name>.jsonl copy ONLY at
  the very end (in archive_run_codex). A hard kill skips all of that. BUT the
  codex runtime writes its native rollout live under CODEX_HOME, and run_codex
  only removes CODEX_HOME on a clean exit (not in a finally) — so after a kill
  the rollout SURVIVES under /tmp/codex-home-<name>-*/ and we recover it as
  raw_trace.jsonl. That is the file every downstream tool (parse_trace.py,
  parse_steps.py, trace_cost.py, ...) actually reads. The synthesized
  <name>.jsonl copy is built in-memory by run_codex and is NOT recoverable
  externally; nothing downstream consumes it, so we skip it and note the kill in
  time.txt instead.

run_codex.py is intentionally left UNMODIFIED.

Usage (same run_codex args, plus monitor knobs):
    python monitor_codex.py <folder> --name <run_name> [--model gpt-5.5]
        [--python-only] [--sf 100]
        [--mem-limit-gb 24] [--interval 2.0] [--consec 5] [--size-cap-mb 100]

Exit code: run_codex's own code on a clean finish; 137 (128+SIGKILL) on a
memory kill.
"""
import argparse
import glob
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

# resolve_trials_dir maps a project folder -> tasks/<task>/trials/<name> exactly
# like run_codex/run_claude do (longest-prefix task match). Importing run_claude
# is cheap (stdlib-only) and avoids importing run_codex (which pulls the heavy
# openai_codex runtime we don't need here).
sys.path.insert(0, str(Path(__file__).parent))
from run_claude import resolve_trials_dir

REPO_ROOT = Path(__file__).parent
# The codex runner launched inside the scope. Overridable via env only for
# testing the monitor loop against a stub (defaults to the real run_codex.py).
RUN_CODEX = Path(os.environ.get("MONITOR_RUN_CODEX", REPO_ROOT / "run_codex.py"))
PARSE_TRACE = REPO_ROOT / "parse_trace.py"

# ── files/dirs to exclude when copying a KILLED trial into trials/ ──────────────
# "Skip all large database files": the live DuckDB db + its WAL, and DuckDB's
# on-disk spill directory (can be many GB under memory pressure). __pycache__ is
# noise. Anything else above --size-cap-mb is skipped generically (catches ad-hoc
# parquet/csv dumps the agent produced) and logged so the omission is never silent.
_SKIP_NAMES = {"db.duckdb", "db.duckdb.wal", "duckdb_tmp", "__pycache__"}
_SKIP_SUFFIXES = (".duckdb", ".duckdb.wal", ".wal", ".tmp")


def _uid() -> int:
    return os.getuid()


def _scope_cgroup_path(unit: str) -> Path:
    uid = _uid()
    return Path(
        f"/sys/fs/cgroup/user.slice/user-{uid}.slice/"
        f"user@{uid}.service/app.slice/{unit}.scope"
    )


def _sanitize_unit(name: str) -> str:
    """Make a valid, unique systemd scope unit name for this run."""
    safe = re.sub(r"[^A-Za-z0-9_.-]", "-", name)[:150]
    return f"paragent-{safe}-{os.getpid()}"


def _run_env() -> dict:
    """systemd-run --user needs XDG_RUNTIME_DIR to reach the user systemd bus;
    it is often unset in non-login shells."""
    env = dict(os.environ)
    env.setdefault("XDG_RUNTIME_DIR", f"/run/user/{_uid()}")
    return env


def _cgroup_pids(cg: Path) -> list[int]:
    """PIDs currently in the scope cgroup (empty if the cgroup is gone)."""
    try:
        return [int(x) for x in (cg / "cgroup.procs").read_text().split()]
    except (FileNotFoundError, ValueError):
        return []


def _kill_scope(cg: Path, unit: str, proc: subprocess.Popen) -> None:
    """Kill EVERY process in the scope's cgroup — not just the process tree.

    ``cgroup.kill`` SIGKILLs the whole cgroup subtree atomically and race-free
    against fork(), catching re-parented daemons / new sessions that pkill-style
    tree-walking would miss (verified). The fallbacks below are defense-in-depth
    for the (unobserved) case where the write fails — they too are cgroup-wide,
    never a bare proc.kill() of the direct child (which would orphan the tree).
    """
    # 1. primary: cgroup.kill
    try:
        (cg / "cgroup.kill").write_text("1")
        return
    except OSError as e:
        print(f"[monitor] cgroup.kill write failed ({e}); trying systemctl stop",
              file=sys.stderr)
    # 2. systemctl stop the scope (also tears down the whole cgroup)
    try:
        subprocess.run(["systemctl", "--user", "stop", f"{unit}.scope"],
                       env=_run_env(), timeout=15,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception as e:
        print(f"[monitor] systemctl stop failed ({e})", file=sys.stderr)
    # 3. last resort: SIGKILL each cgroup member directly, a few passes to catch
    #    any that forked between reads.
    for _ in range(5):
        pids = _cgroup_pids(cg)
        if not pids:
            break
        for pid in pids:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            except PermissionError:
                print(f"[monitor] cannot SIGKILL pid {pid} (permission)",
                      file=sys.stderr)
        time.sleep(0.2)
    # belt-and-suspenders for the direct child (systemd-run) handle
    if proc.poll() is None:
        try:
            proc.kill()
        except Exception:
            pass


def _find_rollout(name: str) -> Path | None:
    """Newest surviving codex native rollout for this run.

    run_codex creates CODEX_HOME via tempfile.mkdtemp(prefix=f"codex-home-{name}-")
    (default temp dir = /tmp), and the codex runtime writes rollout-*.jsonl under
    it live. A killed run never cleaned it up, so it is still there.
    """
    rollouts: list[Path] = []
    for home in glob.glob(f"/tmp/codex-home-{name}-*"):
        rollouts.extend(Path(home).rglob("rollout-*.jsonl"))
    if not rollouts:
        return None
    return max(rollouts, key=lambda p: p.stat().st_mtime)


def _cleanup_codex_homes(name: str) -> None:
    for home in glob.glob(f"/tmp/codex-home-{name}-*"):
        shutil.rmtree(home, ignore_errors=True)


def _make_ignore(size_cap_mb: int):
    cap = size_cap_mb * 1024 * 1024

    def ignore(dirpath: str, names: list[str]) -> set[str]:
        skip: set[str] = set()
        for n in names:
            if n in _SKIP_NAMES or n.endswith(_SKIP_SUFFIXES):
                skip.add(n)
                continue
            full = os.path.join(dirpath, n)
            try:
                if os.path.isfile(full) and os.path.getsize(full) > cap:
                    mb = os.path.getsize(full) // (1024 * 1024)
                    print(f"[monitor] skipping large file ({mb} MiB): {full}")
                    skip.add(n)
            except OSError:
                pass
        return skip

    return ignore


def archive_killed_trial(folder: Path, name: str, reason: str, size_cap_mb: int) -> None:
    """Reproduce run_codex's archive for a trial we hard-killed.

    Mirrors run_codex.archive_run_codex, adapted for an external kill:
      1. recover the surviving rollout -> <folder>/raw_trace.jsonl
      2. parse_trace.py -> raw_trace.html + time.txt (note the kill; no final answer)
      3. delete db.duckdb (+ WAL)
      4. copy <folder> -> tasks/<task>/trials/<name>, skipping large DB files
      5. move <folder> -> <parent>/projects/<name>
      6. remove the leftover CODEX_HOME(s)
    """
    folder = folder.resolve()
    if not folder.is_dir():
        print(f"[monitor] WARNING: project folder {folder} missing; nothing to archive")
        return

    # 1. rollout -> raw_trace.jsonl
    raw_trace = folder / "raw_trace.jsonl"
    rollout = _find_rollout(name)
    if rollout is not None:
        shutil.copy2(rollout, raw_trace)
        print(f"[monitor] recovered rollout -> {raw_trace} ({rollout})")
    else:
        print(f"[monitor] WARNING: no surviving rollout for '{name}'; "
              f"raw_trace.jsonl will be absent")

    # 2. parse_trace.py -> raw_trace.html + time.txt
    latency, parse_err = "", ""
    if raw_trace.exists():
        try:
            proc = subprocess.run(
                [sys.executable, str(PARSE_TRACE), str(raw_trace),
                 "-o", str(folder / "raw_trace.html")],
                capture_output=True, text=True,
            )
            latency = "".join(
                line + "\n" for line in proc.stdout.splitlines()
                if not line.startswith("Written → ")
            )
            if proc.returncode != 0 or proc.stderr.strip():
                parse_err = proc.stderr.strip()
        except Exception as e:
            parse_err = f"{type(e).__name__}: {e}"
            print(f"[monitor] WARNING: parse_trace.py failed: {parse_err}")
    with open(folder / "time.txt", "w") as tf:
        tf.write(f"$ python {PARSE_TRACE} {raw_trace}\n")
        tf.write(latency)
        if parse_err:
            tf.write(f"\n[parse_trace error]\n{parse_err}\n")
        tf.write(f"\n[MEMORY-KILLED] {reason}\n")
    print(f"[monitor] latency + kill note -> {folder / 'time.txt'}")

    # 3. remove the big live DB files (also handled by the copy ignore, but drop
    #    them from the source too so the moved projects/ copy is slim)
    for dbname in ("db.duckdb", "db.duckdb.wal"):
        p = folder / dbname
        if p.exists():
            p.unlink()
            print(f"[monitor] removed {p}")

    # 4. copy into tasks/<task>/trials/, skipping large DB files
    trials_dst = resolve_trials_dir(folder)
    if trials_dst is not None:
        trials_dst.parent.mkdir(parents=True, exist_ok=True)
        if trials_dst.exists():
            shutil.rmtree(trials_dst)
        shutil.copytree(folder, trials_dst, ignore=_make_ignore(size_cap_mb))
        print(f"[monitor] copied -> {trials_dst}")
    else:
        print(f"[monitor] WARNING: no matching task for '{folder.name}'; "
              f"skipping trials/ copy")

    # 5. move the project under <parent>/projects/
    projects_dir = folder.parent / "projects"
    projects_dir.mkdir(parents=True, exist_ok=True)
    moved = projects_dir / folder.name
    if folder.parent.name == "projects":
        print("[monitor] already under projects/; not moving")
    else:
        if moved.exists():
            shutil.rmtree(moved)
        shutil.move(str(folder), str(moved))
        print(f"[monitor] moved -> {moved}")

    # 6. drop the leftover CODEX_HOME(s)
    _cleanup_codex_homes(name)


def main():
    ap = argparse.ArgumentParser(description="Memory-monitored codex trial runner.")
    ap.add_argument("folder", type=Path, help="Project directory (contains task.md)")
    ap.add_argument("--name", required=True, help="Run name (forwarded to run_codex.py)")
    ap.add_argument("--model", default="gpt-5.5")
    ap.add_argument("--python-only", action="store_true")
    ap.add_argument("--sf", default=None)
    # monitor knobs
    ap.add_argument("--mem-limit-gb", type=float, default=24.0,
                    help="Kill the trial if scope memory stays above this (GiB).")
    ap.add_argument("--interval", type=float, default=2.0,
                    help="Seconds between memory samples.")
    ap.add_argument("--consec", type=int, default=5,
                    help="Consecutive over-limit samples before killing "
                         "(default 5 x 2s = ~10s sustained).")
    ap.add_argument("--size-cap-mb", type=int, default=100,
                    help="When archiving a killed trial, also skip any single "
                         "file larger than this (MiB).")
    args = ap.parse_args()

    folder = args.folder.resolve()
    if not folder.is_dir():
        print(f"[monitor] error: '{folder}' is not a directory", file=sys.stderr)
        sys.exit(1)

    limit_bytes = int(args.mem_limit_gb * 1024 ** 3)
    unit = _sanitize_unit(args.name)
    cg = _scope_cgroup_path(unit)
    mem_file = cg / "memory.current"

    cmd = [
        "systemd-run", "--user", "--scope", f"--unit={unit}", "--collect",
        sys.executable, str(RUN_CODEX), str(folder),
        "--name", args.name, "--model", args.model,
    ]
    if args.python_only:
        cmd.append("--python-only")
    if args.sf is not None:
        cmd += ["--sf", str(args.sf)]

    print(f"[monitor] launching in scope {unit}.scope")
    print(f"[monitor] limit={args.mem_limit_gb} GiB  interval={args.interval}s  "
          f"consec={args.consec} (~{args.interval * args.consec:.0f}s sustained)")
    print(f"[monitor] cmd: {' '.join(cmd)}")
    proc = subprocess.Popen(cmd, env=_run_env())

    # Wait for the scope cgroup to materialize (systemd startup is ~sub-second).
    deadline = time.time() + 15
    while time.time() < deadline:
        if proc.poll() is not None:
            break  # run_codex exited before we could attach (fast failure)
        if mem_file.exists():
            break
        time.sleep(0.2)

    if not mem_file.exists() and proc.poll() is None:
        print("[monitor] WARNING: scope cgroup never appeared; running WITHOUT "
              "memory monitoring", file=sys.stderr)
        proc.wait()
        sys.exit(proc.returncode)

    # ── monitor loop ──────────────────────────────────────────────────────────
    consec = 0
    killed = False
    peak = 0
    while True:
        ret = proc.poll()
        if ret is not None:
            break  # run_codex finished on its own -> it archived itself
        try:
            cur = int(mem_file.read_text().strip())
        except (FileNotFoundError, ValueError):
            cur = 0  # scope tearing down; treat as not-over
        peak = max(peak, cur)
        over = cur > limit_bytes
        consec = consec + 1 if over else 0
        if over:
            print(f"[monitor] mem={cur / 1024**3:.2f} GiB > "
                  f"{args.mem_limit_gb} GiB  ({consec}/{args.consec})")
        if consec >= args.consec:
            reason = (f"scope memory stayed above {args.mem_limit_gb} GiB for "
                      f"{args.consec} consecutive samples "
                      f"(~{args.interval * args.consec:.0f}s); peak "
                      f"{peak / 1024**3:.2f} GiB.")
            print(f"[monitor] KILLING trial: {reason}")
            _kill_scope(cg, unit, proc)
            killed = True
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                print("[monitor] WARNING: run_codex did not exit within 30s "
                      "after kill", file=sys.stderr)
            # Confirm the cgroup actually drained — no Codex process survived.
            leftover = []
            for _ in range(10):
                leftover = _cgroup_pids(cg)
                if not leftover and not cg.exists():
                    break
                time.sleep(0.2)
            if leftover:
                print(f"[monitor] WARNING: {len(leftover)} process(es) still in "
                      f"scope after kill: {leftover}", file=sys.stderr)
            else:
                print("[monitor] confirmed: scope fully drained (no survivors)")
            break
        time.sleep(args.interval)

    if killed:
        print(f"[monitor] peak memory this trial: {peak / 1024**3:.2f} GiB")
        archive_killed_trial(folder, args.name, reason, args.size_cap_mb)
        sys.exit(137)  # 128 + SIGKILL

    print(f"[monitor] run_codex exited on its own (code {proc.returncode}); "
          f"peak memory {peak / 1024**3:.2f} GiB")
    sys.exit(proc.returncode)


if __name__ == "__main__":
    main()
