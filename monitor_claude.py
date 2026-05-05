#!/usr/bin/env python3
"""
Monitor running run_claude.py agents.
Usage: python monitor_claude.py [--tail N] [--interval S]
"""
import argparse
import os
import shutil
import subprocess
import time
from pathlib import Path

TMP_CLAUDE = Path("/tmp/claude-1000")
CLAUDE_PROJECTS = Path.home() / ".claude" / "projects"

RESET  = "\033[0m"
BOLD   = "\033[1m"
CYAN   = "\033[36m"
GREEN  = "\033[32m"
YELLOW = "\033[33m"
RED    = "\033[31m"
DIM    = "\033[2m"
BLUE   = "\033[34m"


def folder_to_project_id(folder: str) -> str:
    return folder.replace("/", "-").replace("_", "-")


def parse_run_claude_processes():
    """Return list of dicts describing each running run_claude.py process."""
    result = subprocess.run(
        ["ps", "axo", "pid,etime,pcpu,pmem,args"],
        capture_output=True, text=True
    )
    agents = []
    for line in result.stdout.splitlines():
        if "run_claude.py" not in line or "monitor_claude" in line:
            continue
        parts = line.split(None, 4)
        if len(parts) < 5:
            continue
        pid, etime, pcpu, pmem, args = parts

        # Extract positional args and flags
        tokens = args.split()
        # Find index of run_claude.py
        try:
            idx = next(i for i, t in enumerate(tokens) if t.endswith("run_claude.py"))
        except StopIteration:
            continue
        pos_args = []
        flags = {}
        i = idx + 1
        while i < len(tokens):
            t = tokens[i]
            if t.startswith("--"):
                key = t.lstrip("-")
                val = tokens[i + 1] if i + 1 < len(tokens) and not tokens[i + 1].startswith("--") else True
                flags[key] = val
                i += 2 if val is not True else 1
            else:
                pos_args.append(t)
                i += 1

        folder = pos_args[0] if len(pos_args) > 0 else None
        prompt_file = pos_args[1] if len(pos_args) > 1 else None

        # Skip invocations that don't use the <folder> <prompt_file> positional style
        if not folder or not Path(folder).is_dir():
            continue

        agents.append({
            "pid": int(pid),
            "etime": etime.strip(),
            "pcpu": pcpu,
            "pmem": pmem,
            "folder": folder,
            "prompt_file": prompt_file,
            "name": flags.get("name", "unknown"),
            "model": flags.get("model", "?"),
            "python_only": "python-only" in flags,
        })
    return agents


def find_session_dirs(folder: str) -> list[Path]:
    """Return session dirs under /tmp/claude-1000/<project-id>/, newest first."""
    if not folder:
        return []
    project_id = folder_to_project_id(folder)
    project_dir = TMP_CLAUDE / project_id
    if not project_dir.exists():
        return []
    dirs = [d for d in project_dir.iterdir() if d.is_dir()]
    dirs.sort(key=lambda d: d.stat().st_mtime, reverse=True)
    return dirs


def find_task_outputs(folder: str, session_id: str = None):
    """Return list of (path, mtime) for real task output files across all sessions, newest first."""
    if not folder:
        return []
    session_dirs = find_session_dirs(folder)
    if session_id:
        session_dirs = [d for d in session_dirs if d.name == session_id] or session_dirs[:1]
    outputs = []
    for sdir in session_dirs:
        tasks_dir = sdir / "tasks"
        if not tasks_dir.exists():
            continue
        for f in tasks_dir.iterdir():
            if not f.name.endswith(".output"):
                continue
            real = f.resolve() if f.is_symlink() else f
            try:
                mtime = real.stat().st_mtime
                outputs.append((real, mtime))
            except FileNotFoundError:
                continue
    outputs.sort(key=lambda x: x[1], reverse=True)
    return outputs


def tail_file(path: Path, n: int) -> list[str]:
    """Return last n lines of a file."""
    try:
        with open(path) as fh:
            lines = fh.readlines()
        return [l.rstrip("\n") for l in lines[-n:]]
    except Exception as e:
        return [f"[error reading {path}: {e}]"]


def count_tool_calls(folder: str) -> int:
    """Count completed tool calls from task output file count across all sessions."""
    return len(find_task_outputs(folder))


def child_pids(parent_pid: int) -> list[int]:
    """Return direct child PIDs."""
    result = subprocess.run(
        ["ps", "--ppid", str(parent_pid), "-o", "pid,pcpu,pmem,stat,args", "--no-headers"],
        capture_output=True, text=True
    )
    children = []
    for line in result.stdout.splitlines():
        parts = line.split(None, 4)
        if parts:
            children.append({
                "pid": int(parts[0]),
                "pcpu": parts[1] if len(parts) > 1 else "?",
                "pmem": parts[2] if len(parts) > 2 else "?",
                "stat": parts[3] if len(parts) > 3 else "?",
                "cmd": parts[4][:60] if len(parts) > 4 else "?",
            })
    return children


def render(agents, tail_n, term_width):
    lines = []
    ts = time.strftime("%H:%M:%S")
    lines.append(f"{BOLD}{CYAN}{'─' * term_width}{RESET}")
    lines.append(f"{BOLD}{CYAN}  Claude Agent Monitor  {DIM}{ts}{RESET}")
    lines.append(f"{CYAN}{'─' * term_width}{RESET}")

    if not agents:
        lines.append(f"{YELLOW}  No run_claude.py processes found.{RESET}")
        return lines

    for ag in agents:
        name = ag["name"]
        model = ag["model"]
        etime = ag["etime"]
        cpu = ag["pcpu"]
        mem = ag["pmem"]
        py_only = f" {DIM}[python-only]{RESET}" if ag["python_only"] else ""
        folder_short = ag["folder"].replace(str(Path.home()), "~") if ag["folder"] else "?"
        n_tools = count_tool_calls(ag["folder"])

        lines.append("")
        lines.append(f"{BOLD}{GREEN}▶ {name}{RESET}{py_only}")
        lines.append(f"  {DIM}model:{RESET} {model}  {DIM}elapsed:{RESET} {etime}  "
                     f"{DIM}cpu:{RESET} {cpu}%  {DIM}mem:{RESET} {mem}%  "
                     f"{DIM}tool calls:{RESET} {n_tools}")
        lines.append(f"  {DIM}folder:{RESET} {folder_short}")

        # Child processes (claude subprocess / python subprocesses)
        children = child_pids(ag["pid"])
        if children:
            for ch in children:
                stat_color = GREEN if "R" in ch["stat"] else DIM
                cmd_short = ch["cmd"][:80]
                lines.append(f"  {DIM}└ pid {ch['pid']} [{stat_color}{ch['stat']}{RESET}{DIM}] "
                              f"cpu:{ch['pcpu']}% mem:{ch['pmem']}%  {RESET}{DIM}{cmd_short}{RESET}")

        # Latest tool output
        outputs = find_task_outputs(ag["folder"])
        if outputs:
            latest_path, latest_mtime = outputs[0]
            age = int(time.time() - latest_mtime)
            age_str = f"{age}s ago" if age < 120 else f"{age//60}m ago"
            lines.append(f"  {DIM}last output:{RESET} {BLUE}{latest_path.name}{RESET}  {DIM}({age_str}){RESET}")
            tail_lines = tail_file(latest_path, tail_n)
            lines.append(f"  {DIM}{'╌' * min(term_width - 4, 60)}{RESET}")
            for tl in tail_lines:
                truncated = tl[:term_width - 6] + ("…" if len(tl) > term_width - 6 else "")
                lines.append(f"  {truncated}")
            lines.append(f"  {DIM}{'╌' * min(term_width - 4, 60)}{RESET}")
        else:
            lines.append(f"  {YELLOW}no task output yet{RESET}")

    lines.append(f"{CYAN}{'─' * term_width}{RESET}")
    lines.append(f"{DIM}  refreshing every {args_global.interval}s — Ctrl+C to quit{RESET}")
    return lines


def main():
    global args_global
    parser = argparse.ArgumentParser(description="Monitor running Claude agents.")
    parser.add_argument("--tail", type=int, default=20, help="Lines of output to show (default 20)")
    parser.add_argument("--interval", type=float, default=3.0, help="Refresh interval in seconds (default 3)")
    args_global = parser.parse_args()

    try:
        while True:
            agents = parse_run_claude_processes()
            term_width = shutil.get_terminal_size((100, 40)).columns
            output = render(agents, args_global.tail, term_width)
            os.system("clear")
            print("\n".join(output))
            time.sleep(args_global.interval)
    except KeyboardInterrupt:
        print(f"\n{DIM}Monitor stopped.{RESET}")


if __name__ == "__main__":
    main()
