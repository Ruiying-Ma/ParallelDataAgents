# Pick 5 con.loop sweeps (workloads) per (task, sf, db) loop setting.
# A workload = the small-sample pass of one con.loop call; job = 8 queries; N = ceil(n_queries/8).
# Candidates come from the agent trace (the "first batch (8 of n queries)" marker), because
# duckloop_events.jsonl is missing for ~40 trials. Only n_queries > 8 (N >= 2).
# Rule (user, 2026-11-16): prefer distinct trials (round-robin), largest n_queries first.
import json, glob, os, re, sys, collections, math
sys.path.insert(0, os.path.expanduser('~/ParallelAgents'))
import trace_simulator as ts
R = os.path.expanduser('~/ParallelAgents/parallel_results/sheet_by_prompt/R_prompt')
R21 = '/tmp/claude-1002/-home-ruiying021120-ParallelAgents/a3b78423-eedd-4a31-af37-191eeef3b065/scratchpad/r20_new'
CELL = {'correlated_pairs': 'T1', 'correlated_pairs_v2': 'T1_v2', 'fd_hard': 'T2', 'fd_hard_a': 'T2_a',
        'gender_spending_pattern': 'T3', 'gender_spending_pattern_b': 'T3_b', 'gender_spending_pattern_c': 'T3_c',
        'habitual_returner_discovery_v2': 'T4', 'habitual_returner_discovery_v2_v1': 'T4_v1',
        'trend_diagnosis_a': 'T5', 'trend_diagnosis_a_c': 'T5_c'}
NAME = re.compile(r'^(.*)_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_(pg_hdd_)?sf(\d+)_.*_(\d{6}_\d{6})$')
MARK = re.compile(r'Estimating the sweep on a sample|first batch \(8 of (\d+) queries\)')

def loops_in_trial(tdir):
    recs = ts.load_records(f'{tdir}/raw_trace.jsonl')
    out = []
    for pi, p in enumerate(ts.segment(recs)):
        if not p.is_shell: continue
        text = ''.join(c.out for c in p.cards)
        ordinal = -1
        for m in MARK.finditer(text):
            if m.group(1) is None: ordinal += 1
            else: out.append(dict(proc=pi, loop_ordinal=ordinal, n_queries=int(m.group(1)),
                                  cmd=p.cmd[:200]))
    return out

trials = [(t, 'R_tab') for t in glob.glob(f'{R}/*/*/ours/*')] + [(t, 'r21') for t in glob.glob(f'{R21}/*')]
cands = collections.defaultdict(list)
for t, src in trials:
    m = NAME.match(os.path.basename(t))
    if not m or m.group(1) not in CELL or not os.path.exists(f'{t}/raw_trace.jsonl'): continue
    key = (f'{CELL[m.group(1)]}_sf{m.group(3)}', 'pg' if m.group(2) else 'duckdb')
    for lp in loops_in_trial(t):
        lp.update(cell=key[0], db=key[1], task=m.group(1), sf=int(m.group(3)), source=src,
                  trial=os.path.basename(t), trial_dir=t, N=math.ceil(lp['n_queries'] / 8))
        cands[key].append(lp)
rows, short = [], []
for key in sorted(cands):
    by_t = collections.defaultdict(list)
    for c in sorted(cands[key], key=lambda c: -c['n_queries']): by_t[c['trial']].append(c)
    order = sorted(by_t, key=lambda t: -by_t[t][0]['n_queries'])
    pick = []
    while len(pick) < 5 and any(by_t.values()):
        for t in order:
            if by_t[t] and len(pick) < 5: pick.append(by_t[t].pop(0))
    for i, p in enumerate(pick): p['wid'] = f'{key[0]}__{key[1]}__w{i + 1}'; rows.append(p)
    if len(pick) < 5: short.append((key, len(pick)))
json.dump(rows, open('selection.json', 'w'), indent=1)
print(len(cands), 'settings with candidates;', len(rows), 'workloads; short:', short)
Ns = sorted(r['N'] for r in rows); print('N min/median/max', Ns[0], Ns[len(Ns) // 2], Ns[-1])
