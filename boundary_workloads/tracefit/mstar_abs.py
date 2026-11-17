# T(m) in seconds per setting, anchored on the MEASURED small-sample sweep time S2 (no T0 proxy):
# stage i cost = S2 * (prod of rho's from D2 up to D_i) * (1-phi)^(stages pruned before it); c per control.
# Tiers: D3 (hypothetical, smaller than our small sample; rho3), D2 small, D1 large, D0 full.
import json, collections, math, statistics as st
L = [json.loads(l) for l in open('loops.jsonl')]
rows = {(r['cell'], r['db']): r for r in json.load(open('settings.json'))}
gm = lambda v: math.exp(st.mean(math.log(x) for x in v))
by = collections.defaultdict(lambda: collections.defaultdict(list))
for l in L:
    if not (l.get('small_done') and l.get('n2') and l.get('small_elapsed_s')): continue
    b = by[(l['cell'], l['db'])]; b['S2'].append(l['small_elapsed_s'])
    if l.get('dec_topk') == 'y' and l.get('n1'): b['phi'].append(1 - l['n1'] / l['n2'])
allphi = [p for b in by.values() for p in b['phi']]; PHI = st.median(allphi)

def T(m, S2, r3, r21, r10, phi, c1, c2):
    # costs on each tier of ALL queries, relative to S2
    full = {3: S2 / r3, 2: S2, 1: S2 * r21, 0: S2 * r21 * r10}
    tiers = {0: [0], 1: [1, 0], 2: [2, 1, 0], 3: [3, 2, 1, 0]}[m]
    tot = sum(full[t] * (1 - phi) ** k for k, t in enumerate(tiers))
    ctl = {0: 0, 1: c2, 2: c1 + c2, 3: 2 * c1 + c2}[m]
    return tot + ctl
out = []; cnt = collections.Counter(); cnt1 = collections.Counter()
print(f"{'setting':20} {'S2':>6} {'phi':>5} {'r21':>5} {'r10':>5} {'c1':>4} {'c2':>4} {'T(0)':>8} {'T(1)':>7} {'T(2)':>6} {'T(3)A1':>7} {'T(3)fl':>7}  m*(A1) m*(floor)")
for k in sorted(by):
    r = rows[k]; b = by[k]
    S2 = st.median(b['S2']); phi = st.median(b['phi']) if len(b['phi']) >= 3 else PHI
    r21 = max(r['rho21'], 1.0); r10 = max(r['rho10'], 1.0); c1, c2 = r['c1'], r['c2']
    Ts_A1 = [T(m, S2, r21, r21, r10, phi, c1, c2) for m in range(4)]
    Ts_fl = [T(m, S2, 1.0, r21, r10, phi, c1, c2) for m in range(4)]
    a = min(range(4), key=lambda m: Ts_A1[m]); f = min(range(4), key=lambda m: Ts_fl[m])
    cnt[a] += 1; cnt1[f] += 1
    out.append(dict(cell=k[0], db=k[1], S2=S2, phi=phi, rho21=r21, rho10=r10, c1=c1, c2=c2, T_A1=Ts_A1, T_floor=Ts_fl, mstar_A1=a, mstar_floor=f))
    print(f"{k[0]+' '+k[1]:20} {S2:6.2f} {phi:5.2f} {r21:5.1f} {r10:5.1f} {c1:4.1f} {c2:4.1f} {Ts_A1[0]:8.1f} {Ts_A1[1]:7.1f} {Ts_A1[2]:6.1f} {Ts_A1[3]:7.1f} {Ts_fl[3]:7.1f}  {a:>3} {f:>6}")
json.dump(out, open('mstar_abs.json', 'w'), indent=1)
print('pooled phi|took large', round(PHI, 3))
print('m* over {0..3}, rho3 = rho21 (A1):', dict(cnt), '   rho3 = 1 (overhead floor):', dict(cnt1))
d = [o['T_A1'][3] - o['T_A1'][2] for o in out]; print('T(3)-T(2) under A1, s: median %.1f  share>0 %.2f' % (st.median(d), sum(x > 0 for x in d) / len(d)))
d = [o['T_A1'][1] - o['T_A1'][2] for o in out]; print('T(1)-T(2), s: median %.1f  share>0 %.2f' % (st.median(d), sum(x > 0 for x in d) / len(d)))
d = [o['T_A1'][0] - o['T_A1'][2] for o in out]; print('T(0)-T(2), s: median %.1f  share>0 %.2f' % (st.median(d), sum(x > 0 for x in d) / len(d)))
