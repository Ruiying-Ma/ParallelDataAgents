"""Extract duckloop sweep scripts (`con.loop(...)`) from a trial's raw_trace.jsonl
into rewrite_rules/samples/<task>/<trial_dirname>/<N>.py.

Naming convention (reverse-engineered from the gender_spending / fd_hard samples and
validated on both): a sample's number is  N = 2 * (function_call ordinal) + 2, where the
function_call ordinal is the 1-based index of the `response_item` whose
payload.type == "function_call" (any tool name). We keep the exec_command calls whose
shell `cmd` contains `con.loop(` -- i.e. the calls that CREATE/RUN a sweep script.

The agent builds these scripts several ways (apply_patch Add File, `cat > f <<PY`, and
derived `cp base f` + a `python -c` template-splice or a `sed`/redirect). Rather than
special-case each, we REPLAY every such cmd's file operations in a throwaway sandbox --
in trace order, so a derived script sees the exact base it was built from -- and snapshot
the target .py after each con.loop cmd. The only thing we neutralise is the actual sweep
run (`python <file>.py`), which would need DuckDB + the DB; `python -c` splices are kept.
An `apply_patch` shim reproduces codex's Add/Update/Delete-File semantics.

Usage:  python extract_scripts.py <raw_trace.jsonl> <out_dir>
"""
import json
import os
import re
import sys
import shutil
import pathlib
import tempfile
import subprocess

APPLY_PATCH_SHIM = r'''#!/usr/bin/env python3
import sys, re, os
text = sys.stdin.read()
# strip the heredoc sentinel wrapper if present
lines = text.split("\n")
i = 0
def rd(path): return open(path).read().split("\n") if os.path.exists(path) else []
while i < len(lines):
    ln = lines[i]
    m = re.match(r"\*\*\* Add File: (.+)", ln)
    if m:
        fn = m.group(1).strip(); body = []; i += 1
        while i < len(lines) and not lines[i].startswith("*** "):
            body.append(re.sub(r"^\+", "", lines[i])); i += 1
        os.makedirs(os.path.dirname(fn) or ".", exist_ok=True)
        open(fn, "w").write("\n".join(body).rstrip("\n") + "\n"); continue
    m = re.match(r"\*\*\* Delete File: (.+)", ln)
    if m:
        fn = m.group(1).strip()
        if os.path.exists(fn): os.remove(fn)
        i += 1; continue
    m = re.match(r"\*\*\* Update File: (.+)", ln)
    if m:
        fn = m.group(1).strip(); i += 1
        cur = rd(fn); out = []; ci = 0
        while i < len(lines) and not lines[i].startswith("*** "):
            h = lines[i]
            if h.startswith("@@"): i += 1; continue
            if h.startswith("-"):
                ci += 1; i += 1; continue
            if h.startswith("+"):
                out.append(h[1:]); i += 1; continue
            # context line
            if ci < len(cur): out.append(cur[ci]); ci += 1
            i += 1
        out += cur[ci:]
        open(fn, "w").write("\n".join(out).rstrip("\n") + "\n"); continue
    i += 1
'''

RUN_RE = re.compile(r'^\s*(?:python3?|py)\s+\S+\.py\b.*$', re.M)


def con_loop_calls(trace_path):
    """Yield (sample_number, cmd) for every exec_command whose cmd defines a con.loop sweep."""
    fc = 0
    for l in pathlib.Path(trace_path).read_text().splitlines():
        d = json.loads(l)
        p = d.get("payload")
        if not isinstance(p, dict) or p.get("type") != "function_call":
            continue
        fc += 1
        if p.get("name") != "exec_command":
            continue
        try:
            cmd = json.loads(p["arguments"]).get("cmd", "")
        except Exception:
            continue
        if "con.loop(" in cmd:
            yield 2 * fc + 2, cmd


def target_file(cmd):
    """The .py file this cmd creates/derives/runs (snapshot target)."""
    for rx in (r'python3?\s+(\S+\.py)\b', r'\bcp\s+\S+\s+(\S+\.py)',
               r'>\s*(\S+\.py)', r'cat\s*>\s*(\S+)\s*<<', r'\*\*\* Add File: (\S+)'):
        m = re.findall(rx, cmd)
        if m:
            return m[-1]
    return None


def main(trace_path, out_dir):
    out_dir = pathlib.Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    sandbox = pathlib.Path(tempfile.mkdtemp(prefix="extract_sweeps_"))
    # apply_patch shim on PATH
    shim = sandbox / "_bin" / "apply_patch"
    shim.parent.mkdir()
    shim.write_text(APPLY_PATCH_SHIM)
    shim.chmod(0o755)
    env = dict(os.environ, PATH=f"{shim.parent}:{os.environ['PATH']}")
    written, missing = [], []
    for num, cmd in con_loop_calls(trace_path):
        tgt = target_file(cmd)
        script = RUN_RE.sub("", cmd)                     # neutralise the DuckDB sweep run
        subprocess.run(["bash", "-c", script], cwd=sandbox, env=env,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        f = sandbox / tgt if tgt else None
        if f and f.exists():
            src = f.read_text().rstrip() + "\n"
            (out_dir / f"{num}.py").write_text(src)
            written.append((num, tgt, len(src)))
        else:
            missing.append((num, tgt))
    shutil.rmtree(sandbox, ignore_errors=True)
    print(f"wrote {len(written)} scripts to {out_dir}")
    for num, tgt, n in written:
        print(f"  {num}.py  <- {tgt}  ({n} bytes)")
    if missing:
        print(f"\n{len(missing)} could not be snapshotted:")
        for num, tgt in missing:
            print(f"  sample#{num}: target={tgt}")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
