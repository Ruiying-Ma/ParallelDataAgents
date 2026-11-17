# Theorem 2 of project_theorem.pdf on our 66 workloads.
# T1 = 100 s (user). N, T, d = T/N, v from project_inputs.json (v measured for 10, median for 56).
# c = LLM time of the batch-1 Y/N control (traces): p10 1.7, median 2.6, p90 5.2 s. z free: 1, 2, 3.
import json, math, numpy as np, matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
T1 = 100.0
C, C_LO, C_HI = 2.6, 1.7, 5.2
ZS = [1, 2, 3]
I = json.load(open('project_inputs.json')); W = I['workloads']

def sigma(N, delta, z, v):
    if delta <= 0: return math.inf
    second = 0 if v == 0 else N / (1 + N * delta ** 2 / (z * v) ** 2)
    s = math.floor(min(N * (1 - delta), second)) + 1
    return s if s <= N - 1 else math.inf

def lam(w, z, c):
    N, T, d, v = w['N'], w['T'], w['d'], w['v']
    s = sigma(N, (T - T1) / T, z, v)
    none = T
    cur = d + c if s <= 1 else T + c                    # current policy {1}
    best = min(none, s * d + c) if s < math.inf else none   # Theorem 2(b)
    return s, none, cur, best

rows = []
for z in ZS:
    for w in W:
        s, none, cur, best = lam(w, z, C)
        _, _, cur_lo, best_lo = lam(w, z, C_LO); _, _, cur_hi, best_hi = lam(w, z, C_HI)
        rows.append(dict(wid=w['wid'], z=z, N=w['N'], T=w['T'], d=w['d'], v=w['v'], v_measured=w['v_measured'],
                         delta=(w['T'] - T1) / w['T'], sigma=None if s == math.inf else s,
                         L_none=none, L_cur=cur, L_best=best, L_cur_c=(cur_lo, cur_hi), L_best_c=(best_lo, best_hi),
                         control_helps=best < none))
json.dump(rows, open('project_results.json', 'w'), indent=1)

# Fig 1: time of the current policy {1} and of the optimal policy, relative to no control, vs T
fig, axes = plt.subplots(1, 3, figsize=(17, 5), sharey=True)
for ax, z in zip(axes, ZS):
    R = [r for r in rows if r['z'] == z]
    T = np.array([r['T'] for r in R])
    for key, ckey, col, mk, lab in [('L_cur', 'L_cur_c', 'tab:red', 'o', 'current {1}'),
                                    ('L_best', 'L_best_c', 'tab:blue', 's', 'optimal (Theorem 2)')]:
        y = np.array([r[key] for r in R]) / T
        lo = np.array([r[ckey][0] for r in R]) / T; hi = np.array([r[ckey][1] for r in R]) / T
        ax.errorbar(T, y, yerr=[y - lo, hi - y], fmt=mk, ms=4, color=col, alpha=.75, elinewidth=.8, label=lab)
    ax.axhline(1, color='k', lw=.7, ls=':'); ax.axvline(T1, color='g', lw=1, ls='--', label='T1 = 100 s')
    ax.set_xscale('log'); ax.set_yscale('log'); ax.grid(alpha=.3, which='both')
    n_help = sum(r['control_helps'] for r in R); n_cur = sum(r['L_cur'] < r['L_none'] for r in R)
    ax.set_title(f'z = {z}: a control helps in {n_help}/66; current {{1}} helps in {n_cur}/66', fontsize=10)
    ax.set_xlabel('T = small-sample sweep time (s)')
    ax.legend(fontsize=8, loc='lower left')
axes[0].set_ylabel('Λ(π) / Λ(∅)')
fig.suptitle('Project controls on our 66 workloads (T1 = 100 s, c = 2.6 s, bars: c = 1.7–5.2 s)', fontsize=12)
fig.tight_layout(rect=(0, 0, 1, .94)); fig.savefig('plots/project_policy_vs_T.png', dpi=110); plt.close(fig)

# Fig 2: where the best control sits: sigma/N vs delta (workloads with delta > 0)
fig, axes = plt.subplots(1, 3, figsize=(17, 5), sharey=True)
for ax, z in zip(axes, ZS):
    R = [r for r in rows if r['z'] == z and r['delta'] > 0]
    for meas, mk in [(True, 'o'), (False, 'x')]:
        Q = [r for r in R if r['v_measured'] == meas]
        x = [r['delta'] for r in Q]; y = [r['sigma'] for r in Q]
        ax.scatter(x, y, marker=mk, c=['tab:blue' if r['control_helps'] else 'tab:gray' for r in Q],
                   label='v measured' if meas else f"v = median {I['v_median']:.3f}")
    for r in R: ax.annotate(f"N={r['N']}", (r['delta'], r['sigma']), fontsize=6, xytext=(3, 3), textcoords='offset points')
    ax.set_yscale('log'); ax.set_xlim(0, 1)
    ax.set_title(f'z = {z}  (blue: control helps)', fontsize=10)
    ax.set_xlabel('δ = (T − T1)/T'); ax.grid(alpha=.3); ax.legend(fontsize=8, loc='upper right')
axes[0].set_ylabel('σ = best boundary (jobs done before the control)')
fig.suptitle('Best boundary σ for the workloads that exceed the budget (T > T1 = 100 s)', fontsize=12)
fig.tight_layout(rect=(0, 0, 1, .94)); fig.savefig('plots/project_sigma.png', dpi=110); plt.close(fig)

for z in ZS:
    R = [r for r in rows if r['z'] == z]
    print(f"z={z}: T>T1 in {sum(r['delta']>0 for r in R)}/66; control helps {sum(r['control_helps'] for r in R)}; "
          f"current {{1}} stops (sigma=1) in {sum(r['sigma']==1 for r in R)}; "
          f"total time none {sum(r['L_none'] for r in R):.0f} s, current {sum(r['L_cur'] for r in R):.0f} s, optimal {sum(r['L_best'] for r in R):.0f} s")
