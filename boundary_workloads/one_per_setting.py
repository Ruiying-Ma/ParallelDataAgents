# One workload per (task, sf, db) setting = the w1 pick (largest n_queries). N = ceil(n/8).
# T here = the ORIGINAL run's small-pass time from the trace's progress table (the "n/n" row's
# elapsed): first batch + pooled rest. It is not yet the sum of per-job times (needs the re-run).
import json, re, sys, os, math
sys.path.insert(0, os.path.expanduser('~/ParallelAgents'))
import trace_simulator as ts
U = {'ns': 1e-9, 'us': 1e-6, 'µs': 1e-6, 'ms': 1e-3, 's': 1, 'min': 60, 'm': 60, 'h': 3600}
def dur(s):
    tot = 0
    for v, u in re.findall(r'([\d.]+)\s*(ns|us|µs|ms|min|s|m|h)\b', s): tot += float(v) * U[u]
    return tot
if __name__ == '__main__':
    MARK = re.compile(r'Estimating the sweep on a sample')
    sel = [r for r in json.load(open('selection.json')) if r['wid'].endswith('__w1')]
    for r in sel:
        p = ts.segment(ts.load_records(f"{r['trial_dir']}/raw_trace.jsonl"))[r['proc']]
        text = ''.join(c.out for c in p.cards).replace('\r', '')
        seg = MARK.split(text)[r['loop_ordinal'] + 1]
        n = r['n_queries']
        rows = re.findall(rf'^\t\s*{n}/{n}\s+(\S+(?: \S+)?)\s+\S+', seg, re.M)
        first = re.findall(r'^\t\s*8/' + str(n) + r'\s+(\S+ \S+)', seg, re.M)
        r['T_orig_s'] = round(dur(rows[-1]), 3) if rows else None
        r['d1_orig_s'] = round(dur(first[0]), 3) if first else None
    json.dump(sel, open('workloads_66.json', 'w'), indent=1)
    print(len(sel))
