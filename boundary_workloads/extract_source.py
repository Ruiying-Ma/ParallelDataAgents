# Recover the exact Python source of a workload's sweep script.
# Replays every exec_command of the trial up to (and including) the target process in a throwaway
# sandbox seeded with the trial's work/ files (CSV etc.; .py files are rebuilt by the replay).
# `python`/`python3` on PATH is a stand-in that RECORDS each invocation's source (file, -c, or
# stdin heredoc) and executes only harmless -c snippets (no DB access); apply_patch is the codex
# shim from rewrite_rules/extract_scripts.py. Returns the recorded sources of the target process.
import json, os, re, shutil, subprocess, sys, tempfile
from pathlib import Path
sys.path.insert(0, os.path.expanduser('~/ParallelAgents'))
sys.path.insert(0, os.path.expanduser('~/ParallelAgents/rewrite_rules'))
import trace_simulator as ts
from extract_scripts import APPLY_PATCH_SHIM

FAKE_PY = r'''#!%s
import sys, os, json
log = os.environ['FAKEPY_LOG']; a = sys.argv[1:]
src, kind = None, None
if a and a[0] == '-c': src, kind = a[1], 'c'
elif not a or a[0] == '-': src, kind = sys.stdin.read(), 'stdin'
else:
    f = next((x for x in a if not x.startswith('-')), None)
    if f and os.path.isfile(f): src, kind = open(f).read(), 'file:' + f
open(log, 'a').write(json.dumps({'argv': a, 'kind': kind, 'src': src}) + '\n')
if kind == 'c' and not any(s in src for s in ('duckdb', 'psycopg', 'connect(', '.loop(')):
    exec(compile(src, '<c>', 'exec'), {'__name__': '__main__'})
'''

def recorded_sources(w):
    recs = ts.load_records(f"{w['trial_dir']}/raw_trace.jsonl")
    procs = ts.segment(recs)
    sb = Path(tempfile.mkdtemp(prefix='bw_src_'))
    work = sb / 'work'; work.mkdir()
    tw = Path(w['trial_dir']) / 'work'
    if tw.is_dir():
        for f in tw.iterdir():
            if f.is_file() and f.suffix != '.py': shutil.copy2(f, work / f.name)
    bind = sb / '_bin'; bind.mkdir()
    for nm in ('python', 'python3'):
        (bind / nm).write_text(FAKE_PY % sys.executable); (bind / nm).chmod(0o755)
    (bind / 'apply_patch').write_text(APPLY_PATCH_SHIM); (bind / 'apply_patch').chmod(0o755)
    env = dict(os.environ, PATH=f'{bind}:{os.environ["PATH"]}', FAKEPY_LOG=str(sb / 'log.jsonl'))
    out = []
    try:
        for pi, p in enumerate(procs[:w['proc'] + 1]):
            if not p.is_shell or not p.cmd: continue
            if (sb / 'log.jsonl').exists(): (sb / 'log.jsonl').unlink()
            # the agent's workdir is its project dir: map any absolute project path to the sandbox
            cmd = re.sub(r'/home/\w+/paragent_projects/[^/\s]+/work', str(work), p.cmd)
            cmd = re.sub(r'/home/\w+/paragent_projects/[^/\s\'"]+', str(work), cmd)
            subprocess.run(['bash', '-c', cmd], cwd=work, env=env, stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, timeout=60, stdin=subprocess.DEVNULL)
            if pi == w['proc'] and (sb / 'log.jsonl').exists():
                out = [json.loads(l) for l in open(sb / 'log.jsonl')]
    finally:
        shutil.rmtree(sb, ignore_errors=True)
    return out
