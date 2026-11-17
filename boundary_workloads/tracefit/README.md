# Trace parse for prune_theorem.pdf (c, rho, phi, T0) — 2026-11-16

Source: all R-prompt loop trials (R tab + r21 top-up), 275 trials, 1654 con.loop calls, 2113 con.execute chains (356 reached full data).

- `parse_loops.py` -> `loops.jsonl` (per con.loop: n2 small-sample queries, n1 queries run on the larger sample (0 if declined), n0 full-data con.execute runs after the loop and before the next one, wrapper elapsed times, decisions and LLM times) and `execs.jsonl` (per con.execute: elapsed on small / large / full).
- LLM time c = wall time between the wrapper's prompt output and the agent's answer, minus tool time in between (record timestamps). c1 = top_k prompt (prune after D2), c2 = first inference after the loop's last results (prune before D0).
- rho21 = large/small and rho10 = full/large come from the con.execute chains (same query on every tier), geometric mean per setting.
- phi = 1 - n1/n2 over loops that took the larger sample (count based).
- `summarize.py` -> `settings.json` (per-setting medians); `mstar_abs.py` -> `mstar_abs.json`: T(m) in seconds anchored on the measured small-sample sweep time S2 (T0 = S2*rho21*rho10); m = 3 adds a hypothetical tier below the small sample with rho3 = rho21 (A1) or rho3 = 1 (overhead floor).
