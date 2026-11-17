# Build the worker run config for every workload (cfg/<wid>.json) + bundle its loop package.
# Sample / tier / sub-sample / row-cap settings follow the code the trials ran (stage_R5 runner)
# and the r21 driver's per-cell sample sizes; the session budget is the one the agent's own
# script set (DuckDB connect kwargs / PRAGMA, PG work_mem + max_parallel_workers_per_gather).
import json, os, re, shutil, sys, ast
SP = '/tmp/claude-1002/-home-ruiying021120-ParallelAgents/a3b78423-eedd-4a31-af37-191eeef3b065/scratchpad'
sys.path.insert(0, f'{SP}/stage_R5/tasks'); sys.path.insert(0, f'{SP}/stage_R5')
import runner as RN
ALLOC = json.load(open(f'{SP}/alloc_cells.json'))
VM = {'w1': 'parallel-worker-1-correlated-pairs', 'w2': 'parallel-worker-2-fd-hard',
      'w3': 'parallel-worker-3-gender-spending-pattern-3', 'w4': 'parallel-worker-4-habitual-returner-discovery',
      'w5': 'parallel-worker-5-trend-diagnosis', 'w6': 'parallel-worker-6-view-reverse-engineering'}
# per (task, sf): small ratio-sample rows for the _PERTABLE_RATIO_SAMPLE_TASKS (r19c/r21 drivers)
SN = {('fd_hard', s): 100000 for s in (10, 20, 40)} | {('fd_hard_a', s): 100000 for s in (10, 20, 40)}
for t in ('habitual_returner_discovery_v2', 'habitual_returner_discovery_v2_v1'):
    SN |= {(t, 10): 5000, (t, 20): 1334, (t, 40): 1503}
for t in ('trend_diagnosis_a', 'trend_diagnosis_a_c'):
    SN |= {(t, 10): 5000, (t, 20): 688, (t, 40): 640}
MAN = {}
for l in open(os.path.expanduser('~/ParallelAgents/parallel_results/sheet_by_prompt/R_prompt/manifest.tsv')).read().splitlines()[1:]:
    c = l.split('\t'); MAN[(c[0], c[1], c[2], c[3])] = c[9]

def budget(src, eng):
    if eng == 'duckdb':
        mem = re.search(r"memory_limit\s*(?:=|:)\s*['\"]([^'\"]+)['\"]", src) or re.search(r"memory_limit\s*=\s*'([^']+)'", src)
        thr = re.search(r"['\"]?threads['\"]?\s*(?:=|:)\s*(\d+)", src) or re.search(r"threads\s*(?:=|TO)\s*(\d+)", src, re.I)
        return {'memory_limit': mem.group(1) if mem else None, 'threads': int(thr.group(1)) if thr else None}
    wm = re.search(r"work_mem\s*(?:=|TO)\s*'?([0-9]+\s*[kKmMgG]?B)'?", src)
    pw = re.search(r"max_parallel_workers_per_gather\s*(?:=|TO)\s*'?(\d+)", src)
    opts = ' '.join(x for x in [f"-c work_mem={wm.group(1).replace(' ', '')}" if wm else '',
                                f"-c max_parallel_workers_per_gather={pw.group(1)}" if pw else ''] if x)
    return {'pg_options': opts or None}

os.makedirs('cfg', exist_ok=True); os.makedirs('pkgs', exist_ok=True)
plan = {}
for w in json.load(open('workloads_66.json')):
    wid, task, sf, eng = w['wid'], w['task'], w['sf'], w['db']
    tnum = w['cell'].rsplit('_sf', 1)[0]; tlabel = re.sub(r'^(T\d)_(\w+)$', r'\1 (\2)', tnum)
    wk = ALLOC[f'{tlabel}|{sf}']['w']
    pkgname = 'duckloop' if eng == 'duckdb' else 'pgloop'
    pk = f'pkgs/{wid}'; shutil.rmtree(pk, ignore_errors=True)
    shutil.copytree(f"{w['trial_dir']}/{pkgname}", f'{pk}/{pkgname}', ignore=shutil.ignore_patterns('__pycache__'))
    src = open(f'data/{wid}/sweep_source.py').read()
    small, _large = RN._loop_subsample(task, str(sf))
    cap = RN._task_row_cap(task)
    cfg = {'wid': wid, 'engine': eng, 'jobs': 5, 'worker': wk, 'vm': VM[wk], 'pkg_parent': f'~/bw/pkgs/{wid}',
           'wdir': f'~/bw/data/{wid}', **budget(src, eng)}
    H = '/home/ruiying021120'
    cfg['pkg_parent'] = cfg['pkg_parent'].replace('~', H); cfg['wdir'] = cfg['wdir'].replace('~', H)
    if eng == 'duckdb':
        d = f'{H}/db_cache/{task}/sf{sf}'
        cfg['sample'] = (f'{d}/db.sample.duckdb__r1_min{SN[(task, sf)]}_max{SN[(task, sf)]}'
                         if task in RN._PERTABLE_RATIO_SAMPLE_TASKS else f'{d}/db.sample.pertable100k.duckdb')
        cfg['env'] = {'DUCKLOOP_SUBSAMPLE': f'{small},{_large}', 'DUCKLOOP_ROW_CAP': cap}
    else:
        pfx = MAN[(tlabel, str(sf), 'PG', 'ours')]
        cfg['pg_prefix'] = pfx
        cfg['env'] = {'PGHOST': 'localhost', 'PGPORT': '5433', 'PGUSER': 'duckloop',
                      'PGPASSFILE': f'{H}/pg_cache/.pgpass_duckloop',
                      'DUCKLOOP_PG_SMALL': ','.join(f'{pfx}_sf{sf}_s{i}' for i in range(1, 6)),
                      'DUCKLOOP_PG_LARGE': ','.join(f'{pfx}_sf{sf}_l{i}' for i in range(1, 6)),
                      'DUCKLOOP_PG_FULL': f'{pfx}_sf{sf}_full',
                      'DUCKLOOP_PG_SIDECAR_DIR': f'{H}/pg_cache/{task}/sf{sf}',
                      'DUCKLOOP_PG_SUBSAMPLE': f'{small},{_large}', 'DUCKLOOP_ROW_CAP': cap}
    json.dump(cfg, open(f'cfg/{wid}.json', 'w'), indent=1)
    plan.setdefault(wk, []).append(wid)
json.dump(plan, open('cfg/plan.json', 'w'), indent=1)
for k, v in sorted(plan.items()): print(k, len(v))
