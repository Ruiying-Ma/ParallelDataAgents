# Optimal number of samples m* vs c/T0, one subfigure per phi, one curve per rho.
# Smooth: m is relaxed to a real number using the closed form of Theorem 1's geometric sum
#   g(m) = sum_{i=0}^m (1-phi)^(m-i) rho^-i = ((1-phi)^(m+1) - rho^-(m+1)) / ((1-phi) - 1/rho),
#   g(m) = rho^-m when phi = 1,
# and m* = argmin_{m >= 0} g(m) + (c/T0) m. Faint steps = the integer optimum.
import numpy as np, matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
RHO = {2.0: 'p25', 8.5: 'median', 12.5: 'p75'}
PHIS = [(1.0, 'φ = 1 (prune everything)'), (0.75, 'φ = 0.75 (p25)'),
        (0.89, 'φ = 0.89 (median)'), (0.96, 'φ = 0.96 (p75)')]
CT = np.logspace(-4, 0, 801)

def g(m, rho, phi):
    q, r = 1 - phi, 1 / rho
    if q == 0: return r ** m
    return (q ** (m + 1) - r ** (m + 1)) / (q - r)

def mstar(m, rho, phi):
    G = g(m, rho, phi)
    return m[np.argmin(G[None, :] + CT[:, None] * m[None, :], axis=1)]

mc = np.linspace(0, 40, 8001)          # real m
mi = np.arange(0, 400, dtype=float)    # integer m
cols = dict(zip(RHO, ['tab:blue', 'tab:orange', 'tab:green']))
fig, axes = plt.subplots(1, len(PHIS), figsize=(18, 4.8), sharey=True)
for ax, (phi, title) in zip(axes, PHIS):
    for rho, lab in RHO.items():
        ax.step(CT, mstar(mi, rho, phi), where='post', color=cols[rho], lw=.8, alpha=.3)
        ax.plot(CT, mstar(mc, rho, phi), color=cols[rho], lw=2, label=f'ρ = {rho} ({lab})')
    ax.axhline(2, color='r', ls='--', lw=1, label='m = 2 (ours)')
    ax.set_xscale('log'); ax.grid(alpha=.3, which='both'); ax.set_ylim(-.3, 14)
    ax.set_title(title, fontsize=11); ax.set_xlabel('c / T0')
    ax.legend(fontsize=8, loc='upper right')
axes[0].set_ylabel('optimal number of samples m*')
fig.suptitle('Optimal m* vs c/T0 (Theorem 1; solid = m relaxed to real, faint steps = integer m*)', fontsize=12)
fig.tight_layout(rect=(0, 0, 1, .94)); fig.savefig('plots/mstar_vs_cT0.png', dpi=110)
print('ok')
