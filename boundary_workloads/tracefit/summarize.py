# Per (cell, db): phi, c, rho, T0 proxies from loops.jsonl / execs.jsonl, and m* from Theorem 1.
import json, collections, math, statistics as st
L = [json.loads(l) for l in open('loops.jsonl')]
X = [json.loads(l) for l in open('execs.jsonl')]
med = lambda v: st.median(v) if v else None
gm = lambda v: math.exp(st.mean(math.log(x) for x in v)) if v else None

def T(m, c, rho, phi):   # T(m)/T0 from Theorem 1, c = c/T0
    return sum((1 - phi) ** (m - i) * rho ** -i for i in range(m + 1)) + c * m
def mstar(c, rho, phi): return min(range(16), key=lambda m: T(m, c, rho, phi))

S = collections.defaultdict(lambda: collections.defaultdict(list))
for l in L:
    k = (l['cell'], l['db'])
    if not l.get('small_done') or not l.get('n2'): continue
    s = S[k]; s['n2'].append(l['n2'])
    if l.get('dec_topk'):                       # reached prune control 1
        s['phi2'].append(1 - l['n1'] / l['n2'])
        s['c1'].append(l['c_topk_s'])
        s['took_large'].append(l['dec_topk'] == 'y')
    if l.get('n1'):                              # reached prune control 2
        s['phi1'].append(max(0.0, 1 - l['n0'] / l['n1']))
        if l.get('c_post_s') is not None: s['c2'].append(l['c_post_s'])
        if l.get('large_ran') and l.get('small_ran'):
            s['rho21_loop'].append((l['large_elapsed_s'] / l['large_ran']) / (l['small_elapsed_s'] / l['small_ran']))
for x in X:
    s = S[(x['cell'], x['db'])]
    if x['s'] and x['l']: s['rho21'].append(x['l'] / x['s'])
    if x['l'] and x['f']: s['rho10'].append(x['f'] / x['l'])
    if x['f']: s['tfull'].append(x['f'])

rows = []
for k in sorted(S):
    s = S[k]
    r = dict(cell=k[0], db=k[1], loops=len(s['n2']), n2_med=med(s['n2']),
             phi2=med(s['phi2']), p_large=st.mean(s['took_large']) if s['took_large'] else None,
             phi1=med(s['phi1']), c1=med(s['c1']), c2=med(s['c2']),
             rho21=gm(s['rho21']), rho10=gm(s['rho10']), n_rho21=len(s['rho21']), n_rho10=len(s['rho10']),
             rho21_loop=gm(s['rho21_loop']), tfull_med=med(s['tfull']), n_full=len(s['tfull']))
    if r['tfull_med'] and r['n2_med']: r['T0'] = r['n2_med'] * r['tfull_med']
    rows.append(r)
json.dump(rows, open('settings.json', 'w'), indent=1)

f = lambda v, p=2: '—' if v is None else (f'{v:.{p}f}' if isinstance(v, float) else str(v))
print(f"{'setting':22} {'loops':>5} {'n2':>6} {'phi2':>6} {'P(lg)':>5} {'phi1':>5} {'c1':>5} {'c2':>5} {'rho21':>6} {'rho10':>6} {'#r10':>4} {'t_full':>6} {'T0':>8} {'c/T0':>7} {'m*':>3}")
for r in rows:
    rho = gm([v for v in (r['rho21'], r['rho10']) if v]) if (r['rho21'] or r['rho10']) else None
    phi = r['phi2']; cT = (r['c1'] / r['T0']) if r.get('T0') and r['c1'] else None
    ms = mstar(cT, rho, min(phi, 0.9999)) if (cT and rho and phi) else None
    r.update(rho=rho, cT0=cT, mstar=ms)
    print(f"{r['cell']+' '+r['db']:22} {r['loops']:>5} {f(r['n2_med'],0):>6} {f(phi,3):>6} {f(r['p_large']):>5} {f(r['phi1']):>5} {f(r['c1'],1):>5} {f(r['c2'],1):>5} {f(r['rho21'],1):>6} {f(r['rho10'],1):>6} {r['n_rho10']:>4} {f(r['tfull_med'],1):>6} {f(r.get('T0'),0):>8} {f(cT,4):>7} {f(ms):>3}")
json.dump(rows, open('settings.json', 'w'), indent=1)
# pooled
allv = collections.defaultdict(list)
for k, s in S.items():
    for n in ('phi2', 'phi1', 'c1', 'c2', 'rho21', 'rho10', 'took_large', 'rho21_loop'): allv[n] += s[n]
print('\nPOOLED: phi2 med %.3f  phi1 med %.3f  P(take large) %.2f  c1 med %.1f s  c2 med %.1f s  rho21 gm %.1f (n=%d)  rho10 gm %.1f (n=%d)  rho21_loop gm %.1f' % (
    med(allv['phi2']), med(allv['phi1']), st.mean(allv['took_large']), med(allv['c1']), med(allv['c2']),
    gm(allv['rho21']), len(allv['rho21']), gm(allv['rho10']), len(allv['rho10']), gm(allv['rho21_loop'])))
for n in ('phi2', 'phi1', 'c1', 'c2', 'rho21', 'rho10'):
    v = sorted(allv[n]); q = lambda p: v[int(p * (len(v) - 1))]
    print(f'  {n:6} n={len(v):4}  p10 {q(.1):8.3f}  p25 {q(.25):8.3f}  p50 {q(.5):8.3f}  p75 {q(.75):8.3f}  p90 {q(.9):8.3f}')
ms = collections.Counter(r['mstar'] for r in rows); print('m* over settings:', dict(ms))
