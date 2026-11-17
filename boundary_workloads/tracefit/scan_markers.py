import collections, re, sys
from common import ts, trials
cnt = collections.Counter(); ex = {}
for t, cell, db in trials():
    for p in ts.segment(ts.load_records(f'{t}/raw_trace.jsonl')):
        for c in p.cards:
            for l in c.out.replace('\r', '').split('\n'):
                if re.search(r'Proceed|Running the|full data|larger sample|Not proceeding|Estimating|Estimated results|Results over|Elapsed', l):
                    k = re.sub(r'\d+(\.\d+)?', '#', l.strip())[:170]
                    k = re.sub(r'\(.*?\)', '(..)', k)
                    cnt[k] += 1; ex.setdefault(k, l.strip()[:200])
for k, v in cnt.most_common(60): print(v, '|', k)
