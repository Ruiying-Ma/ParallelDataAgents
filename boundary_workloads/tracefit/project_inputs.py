# Inputs for project_theorem.pdf per workload (66): N (jobs), T (small-pass time of the ORIGINAL run,
# from the trace's n/n progress row; 11 are the wrapper's ETA because the agent stopped after job 1),
# d = T/N, v = CV of per-job times. v is measured only for the 10 workloads re-run on workers
# (first 5 jobs, jobs.jsonl); the other 56 get the median v of those 10.
import json, re, sys, os, math, statistics as st
sys.path.insert(0, '..'); sys.path.insert(0, os.path.expanduser('~/ParallelAgents'))
import trace_simulator as ts
from one_per_setting import dur
MARK = re.compile(r'Estimating the sweep on a sample')
W = json.load(open('../workloads_66.json'))
for r in W:
    if r.get('T_orig_s'): continue
    p = ts.segment(ts.load_records(f"{r['trial_dir']}/raw_trace.jsonl"))[r['proc']]
    seg = MARK.split(''.join(c.out for c in p.cards).replace('\r', ''))[r['loop_ordinal'] + 1]
    n = r['n_queries']
    rows = re.findall(rf'^\t\s*{n}/{n}\s+(\S+(?: \S+)?)\s+\S+', seg, re.M)
    if rows: r['T_orig_s'] = round(dur(rows[-1]), 3); r['T_src'] = 'measured (filled)'; continue
    # agent stopped after job 1: T = elapsed + the wrapper's ETA (same convention as the other ETA rows)
    m = re.search(rf'^\t\s*8/{n}\s+(\S+ \S+)\s+\S+ \S+\s+(\S+ \S+)', seg, re.M)
    if m: r['T_orig_s'] = round(dur(m.group(1)) + dur(m.group(2)), 3); r['T_src'] = 'ETA (agent stopped after job 1, filled)'
vs = {}
for r in W:
    f = f"../data/{r['wid']}/jobs.jsonl"
    if os.path.exists(f):
        d = [json.loads(l)['d_s'] for l in open(f)]
        vs[r['wid']] = st.stdev(d) / st.mean(d)
VMED = st.median(vs.values())
out = []
for r in W:
    if not r.get('T_orig_s'): print('no T:', r['wid']); continue
    out.append(dict(wid=r['wid'], cell=r['cell'], db=r['db'], N=r['N'], T=r['T_orig_s'], T_src=r.get('T_src'),
                    d=r['T_orig_s'] / r['N'], v=vs.get(r['wid'], VMED), v_measured=r['wid'] in vs))
json.dump(dict(v_median=VMED, v_measured=vs, workloads=out), open('project_inputs.json', 'w'), indent=1)
print(len(out), 'workloads; v measured:', {k.split('__w')[0]: round(x, 3) for k, x in vs.items()}, 'median', round(VMED, 3))
