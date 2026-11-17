import sys, os, re, glob
sys.path.insert(0, os.path.expanduser('~/ParallelAgents'))
import trace_simulator as ts
R = os.path.expanduser('~/ParallelAgents/parallel_results/sheet_by_prompt/R_prompt')
R21 = '/tmp/claude-1002/-home-ruiying021120-ParallelAgents/a3b78423-eedd-4a31-af37-191eeef3b065/scratchpad/r20_new'
CELL = {'correlated_pairs': 'T1', 'correlated_pairs_v2': 'T1_v2', 'fd_hard': 'T2', 'fd_hard_a': 'T2_a',
        'gender_spending_pattern': 'T3', 'gender_spending_pattern_b': 'T3_b', 'gender_spending_pattern_c': 'T3_c',
        'habitual_returner_discovery_v2': 'T4', 'habitual_returner_discovery_v2_v1': 'T4_v1',
        'trend_diagnosis_a': 'T5', 'trend_diagnosis_a_c': 'T5_c'}
NAME = re.compile(r'^(.*)_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_(pg_hdd_)?sf(\d+)_.*_(\d{6}_\d{6})$')
def trials():
    for t in glob.glob(f'{R}/*/*/ours/*') + glob.glob(f'{R21}/*'):
        m = NAME.match(os.path.basename(t))
        if m and m.group(1) in CELL and os.path.exists(f'{t}/raw_trace.jsonl'):
            yield t, f'{CELL[m.group(1)]}_sf{m.group(3)}', 'pg' if m.group(2) else 'duckdb'
