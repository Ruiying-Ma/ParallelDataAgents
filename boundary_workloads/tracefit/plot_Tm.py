# T(m)/T(0) = g(m) + (c/T0) m  (Theorem 1, prune_theorem.pdf), g(m) = sum_{i=0}^m (1-phi)^(m-i) rho^-i.
# Only c/T0 matters. rho and phi from the trace parse (tracefit/README.md):
#   rho = large/small time of the same query: p25 2.0, p50 8.5, p75 12.5
#   phi = 1 (prune everything), or p25 0.75 / p50 0.89 / p75 0.96 when the agent continues
# c/T0 is a free parameter (T0 is not in the traces).
# T(m)/T(0) vs m for 5 c/T0 values; m* for every c/T0 is in plot_mstar.py.
# By Theorem 1(b), m beats m-1 iff c/T0 < theta_m = phi*g(m-1) - rho^-m.
import numpy as np, matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
MMAX = 400
CT = [0.001, 0.003, 0.01, 0.03, 0.1]
RHO = [2.0, 8.5, 12.5]
PHIS = {'phi1': (1.0, 'φ = 1 (prune everything)'), 'phi075': (0.75, 'φ = 0.75 (p25)'),
        'phi089': (0.89, 'φ = 0.89 (median)'), 'phi096': (0.96, 'φ = 0.96 (p75)')}
GRID = np.logspace(-4, 0, 1201)

def gs(rho, phi):   # g(0..MMAX-1) via g(m) = rho^-m + (1-phi) g(m-1)  (proof of 1(b))
    out = [1.0]
    for m in range(1, MMAX): out.append(rho ** -m + (1 - phi) * out[-1])
    return np.array(out)
def g(m, rho, phi): return gs(rho, phi)[m]
def ratio(m, ct, rho, phi): return g(m, rho, phi) + ct * m
def mstar(ct, rho, phi):
    return int(np.argmin(gs(rho, phi) + ct * np.arange(MMAX)))

cols = plt.cm.viridis(np.linspace(0, .9, len(CT)))
for key, (phi, title) in PHIS.items():
    fig, axes = plt.subplots(1, len(RHO), figsize=(15, 4.8)); axes = axes[None, :]
    for b, rho in enumerate(RHO):
        ax = axes[0, b]
        opt = {ct: mstar(ct, rho, phi) for ct in CT}
        M = np.arange(0, max(8, max(opt.values()) + 2))
        for ct, col in zip(CT, cols):
            y = np.array([ratio(m, ct, rho, phi) for m in M]); ms = opt[ct]
            ax.plot(M, y, 'o-', ms=3, color=col, label=f'c/T0 = {ct:g}, m*={ms}')
            ax.plot(ms, y[ms], '*', ms=13, color=col, mec='k')
        ax.axhline(1, color='k', lw=.6, ls=':'); ax.axvline(2, color='r', lw=.8, ls='--')
        ax.set_yscale('log'); ax.grid(alpha=.3, which='both')
        ax.set_title(f'ρ = {rho}', fontsize=10); ax.set_xlabel('number of samples m')
        ax.legend(fontsize=8, loc='upper right')
        if b == 0: ax.set_ylabel('T(m) / T(0)')

    fig.suptitle(f'T(m)/T(0) vs m, {title}.  ★ = m*;  red dashed: m = 2 (ours);  m* for other c/T0: mstar_vs_cT0.png', fontsize=11)
    fig.tight_layout(rect=(0, 0, 1, .95)); fig.savefig(f'plots/Tm_{key}.png', dpi=110); plt.close(fig)
print('ok')
