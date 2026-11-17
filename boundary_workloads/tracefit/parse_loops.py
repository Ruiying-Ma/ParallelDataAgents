# Parse every con.loop instance and every full-data con.execute in the R-prompt loop trials.
# Per loop: n2 (queries on the small sample), n1 (queries run on the larger sample, 0 if declined),
# n0 (full-data con.execute runs attributed to the loop = after it, before the next loop),
# the wrapper's elapsed times, and the LLM time c at each decision.
# Out: loops.jsonl, execs.jsonl
import json, re, sys
from common import ts, trials

def dur(s):
    v, u = s.split()
    return float(v) * {'ms': 1e-3, 's': 1, 'min': 60, 'hr': 3600}[u]
D = r'([\d.]+ (?:ms|s|min|hr))'
ROW = re.compile(r'^\s*(\d+)/(\d+)\s+' + D)
TOPK_ASK = re.compile(r'Running (?:the top_k=\S+ \((\d+)\)|all (\d+)) queries on a larger sample is estimated at ' + D)
TOPK_RUN = re.compile(r'Running (?:the top_k=\S+ \((\d+)\)|all (\d+)) queries on a larger sample\.\.\.')
E_SMALL = re.compile(r'Elapsed on the estimation: ' + D)
E_LARGE = re.compile(r'Elapsed on the estimation on the larger sample: ' + D)
E_FULL = re.compile(r'Elapsed on the full data: ' + D)

def llm_time(recs, i, j):
    """LLM time between record i and j: wall minus tool time (fc -> its fco) inside (i, j]."""
    t = lambda k: ts._ts_ms(recs[k]['timestamp']) / 1e3
    wall = t(j) - t(i)
    open_calls, tool = {}, 0.0
    for k in range(i + 1, j + 1):
        r = recs[k]
        if ts._is_fc(r): open_calls[r['payload'].get('call_id')] = t(k)
        elif ts._is_fco(r):
            s = open_calls.pop(r['payload'].get('call_id'), None)
            if s is not None: tool += t(k) - s
    return wall - tool

def next_fc(recs, i):
    for k in range(i + 1, len(recs)):
        if ts._is_fc(recs[k]): return k
    return None

loops_out, execs_out = [], []
for tdir, cell, db in trials():
    recs = ts.load_records(f'{tdir}/raw_trace.jsonl')
    procs = ts.segment(recs)
    trial = tdir.rstrip('/').split('/')[-1]
    loops, execs = [], []
    for pi, p in enumerate(procs):
        if not p.is_shell: continue
        ordinal, L, X, pending = -1, None, None, None   # pending = (kind, obj, idx_out of prompt card)
        stage = None
        for c in p.cards:
            if c.ctype == 'decision' and pending:
                kind, obj, io = pending
                ans = (c.chars or '').strip().lower()[:1]
                obj[f'dec_{kind}'] = ans
                obj[f'c_{kind}_s'] = round(llm_time(recs, io, c.idx_call), 2)
                if kind == 'batch1' and ans == 'n': obj['stopped_batch1'] = True
                if kind == 'topk' and ans == 'n': obj['n1'] = 0
                pending = None
            for line in c.out.replace('\r', '').split('\n'):
                if 'Estimating the sweep on a sample' in line:
                    ordinal += 1
                    L = dict(trial=trial, cell=cell, db=db, proc=pi, loop_ordinal=ordinal,
                             start_rec=c.idx_out, n2=None, n1=None)
                    loops.append(L); stage = 'small'; X = None
                    continue
                m = re.search(r'first batch \(8 of (\d+) queries\)', line)
                if m and L: L['n2'] = int(m.group(1))
                if 'Proceed with the rest of the estimation pass' in line and L: pending = ('batch1', L, c.idx_out)
                m = re.search(r'Estimated results for all (\d+) queries', line)
                if m and L: L['n2'] = int(m.group(1)); L['small_done'] = True
                m = ROW.match(line)
                if m and L and stage in ('small', 'large'):
                    L[f'{stage}_ran'] = int(m.group(1)); L[f'{stage}_elapsed_s'] = dur(m.group(3))
                m = TOPK_ASK.search(line)
                if m and L:
                    L['n1_offered'] = int(m.group(1) or m.group(2)); L['large_est_s'] = dur(m.group(3))
                    pending = ('topk', L, c.idx_out)
                m = TOPK_RUN.search(line)
                if m and L: L['n1'] = int(m.group(1) or m.group(2)); stage = 'large'
                if 'Results over a larger sample' in line and L: L['large_done'] = True; L['end_rec'] = c.idx_out; stage = None
                if 'Not proceeding to a larger sample' in line and L and stage == 'small' and L.get('small_done'):
                    L['end_rec'] = c.idx_out; stage = None
                # con.execute chain
                m = E_SMALL.search(line)
                if m:
                    X = dict(trial=trial, cell=cell, db=db, proc=pi, rec=c.idx_out, s=dur(m.group(1)), l=None, f=None)
                    execs.append(X); pending = ('x_small', X, c.idx_out)
                m = E_LARGE.search(line)
                if m and X: X['l'] = dur(m.group(1)); pending = ('x_large', X, c.idx_out)
                m = E_FULL.search(line)
                if m and X: X['f'] = dur(m.group(1)); X['full_rec'] = c.idx_out
    # attribute full-data execs to the latest loop that started before them
    loops.sort(key=lambda L: L['start_rec'])
    for L in loops:
        L['n0'] = 0; L['full_elapsed_s'] = []
        if L.get('n1') is None and L.get('small_done'): L['n1'] = 0
    for X in execs:
        prev = [L for L in loops if L['start_rec'] < X['rec']]
        X['loop'] = (prev[-1]['proc'], prev[-1]['loop_ordinal']) if prev else None
        if prev and X['f'] is not None:
            prev[-1]['n0'] += 1; prev[-1]['full_elapsed_s'].append(X['f'])
            prev[-1].setdefault('first_full_rec', X['full_rec'])
    for L in loops:
        e = L.get('end_rec')
        if e is not None:
            k = next_fc(recs, e)
            if k: L['c_post_s'] = round(llm_time(recs, e, k), 2)   # first inference after the loop's results
            # LLM time and turns from loop end to the first full-data run
            if L.get('first_full_rec'):
                j = L['first_full_rec']
                L['llm_to_full_s'] = round(llm_time(recs, e, j), 2)
                L['turns_to_full'] = sum(ts._is_fc(recs[k]) for k in range(e + 1, j + 1))
    loops_out += loops; execs_out += execs
with open('loops.jsonl', 'w') as f:
    for L in loops_out: f.write(json.dumps(L) + '\n')
with open('execs.jsonl', 'w') as f:
    for X in execs_out: f.write(json.dumps(X) + '\n')
print(len(loops_out), 'loops;', len(execs_out), 'execs;', sum(1 for X in execs_out if X['f']), 'full runs')
