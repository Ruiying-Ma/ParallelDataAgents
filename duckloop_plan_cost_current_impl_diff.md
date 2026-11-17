I compared my implemented plan_cost against lines 1–108 line by line. There are many mismatches, because the two models are structurally different: the doc produces an absolute wall-clock time from calibrated hardware constants, while my plan_cost produces a dimensionless work number whose only use is the ratio Ef/Es. I map the pieces first, then list every mismatch.

Rough correspondence. My per-operator cost ≈ the doc's CpuWork (but with spill folded in). My internal working_set ≈ the doc's Bytes. Nothing in mine corresponds to the doc's W_io, BW, p, c_io, or the final max().

## Structural / output mismatches

1. One number vs two. Doc: every operator carries two separate quantities, CpuWork and Bytes. Mine: an operator returns a single cost; working_set is internal and is used only for the spill test, never summed or returned.
2. Absolute time vs ratio. Doc: PlanEstimate returns a time, max(W_cpu/p, W_io/BW), using calibrated per-tuple/per-byte constants, thread count p, and bandwidth BW. Mine: returns unitless work; the time is derived elsewhere as sample_time × Ef/Es. Mine has no p, no BW, no absolute constants.
3. CPU/IO split vs single sum. Doc: keeps W_cpu and W_io separate and takes their max. Mine: has no IO term at all; spill is folded into the same cost via a multiplier.
4. Sum over roles vs over operators. Doc: sums over (operator, role), so a hash join contributes a BUILD term and a PROBE term separately. Mine: counts each operator once; a join contributes one combined number.
5. Calibrated constants vs none. Doc: uses c_scan, c_hash, c_lookup, c_copy, c_gather, c_finalize, c_cmp, c_move, c_part, c_merge, c_io. Mine: has none of these; every per-tuple weight is implicitly 1.
6. Per-tuple expression cost E(·). Doc: weights work by expression complexity in SCAN E(filters), SORT E(keys), PRODUCT E(cond), MERGE. Mine: has no expression-cost notion anywhere.

## Per-operator CpuWork mismatches

7. Scan. Doc: card_raw·ncols·c_scan + card_raw·E(filters), and distinguishes card_raw (pre-filter) from card. Mine: flat rows_in; no column count, no filter cost, no raw-vs-output distinction.
8. Join not split into build/probe. Doc: PROBE = card_R·(c_hash+c_lookup)+card·c_gather and BUILD = card_L·(c_hash+c_copy), as two roles. Mine: a single join cost build_rows + probe_rows, no gather/lookup/hash terms.
9. Aggregate. Doc: card_in·(c_hash+SumUpdate) + card·c_finalize. Mine: flat rows_in; no per-aggregate update term, no finalize-over-groups term.
10. Sort. Doc: card_in·log2(card_in)·c_cmp·E(keys) + card_in·c_move. Mine: rows_in·log2(rows_in); no c_cmp, no key-expression weight, no move term.
11. Top-N. Doc: a distinct class, card_in·log2(N)·c_cmp. Mine: TOP_N is in the streaming set, so cost is flat rows_in.
12. Cross / nested-loop join. Doc: PRODUCT = card_L·card_R·E(cond), quadratic. Mine: CROSS_PRODUCT and NESTED_LOOP_JOIN are in the join set, so cost is linear build_rows + probe_rows. This is a large mismatch.
13. Merge join. Doc: MERGE = SortCost(L)+SortCost(R)+(...)·c_merge. Mine: PIECEWISE_MERGE_JOIN is treated as a hash join (build+probe plus a pointer table).
14. Materialize. Doc: MATERIALIZE = card_in·ncols·c_copy with its own Bytes. Mine: no materialize class inside plan_cost; such a node falls to the streaming default rows_in. Materialization is priced in a separate function, not here.
15. Unknown / FREE operators. Doc: FREE returns 0. Mine: any unrecognized operator returns rows_in, not 0.

## Bytes / footprint mismatches

16. Group count source. Doc GROUP Bytes uses card(o), the aggregate's estimated output rows from EXPLAIN. Mine uses groups = min(∏ NDV(keys), rows_in), derived from the sidecar NDVs, not the plan's output cardinality. This is a deliberate difference in mine.
17. Aggregate validity term. Doc GROUP Bytes: card·(width(keys+aggstate)+8) where +8 is the stored hash. Mine adds a separate validity_bytes(#keys+#aggs) term on top of the +8. Mine has an extra validity term the doc lacks.
18. Exact COUNT(DISTINCT) per-group term. Mine adds distinct_bytes = min(NDV(x), rows_in/groups)·width(x) per group. Doc's GROUP Bytes has no such term.
19. Join build columns. Doc BUILD Bytes: card_L·(width(buildcols)+16) over all build columns. Mine: width(join_keys) only (plus validity, hash, next-pointer), floored at 16. Mine costs only the keys, not the full build payload.
20. Sort payload. Doc SORT Bytes: card_in·width(keys+payload), including payload columns. Mine: width(sort_keys) only, floored at 16, plus an 8-byte overhead. Mine omits payload and substitutes a floor and a constant.
21. Materialize Bytes. Doc: card·width(outcols). Mine: not modeled in plan_cost at all.

## Budget and spill-cost mismatches

22. Budget value. Doc: M = c·memory_limit, c ≈ 0.6–0.8, not divided by threads. Mine: budget = memory_limit / threads, no c factor.
23. Spill as overflow bytes vs boolean+passes. Doc: Spilled(o) = max(0, Bytes − M), a continuous byte overflow. Mine: a boolean working_set > budget, then passes = ceil(working_set/budget).
24. Spill cost shape. Doc: SpillCost returns (extra_cpu, io_bytes); e.g. GROUP (card_in·c_part, s), BUILD ((card_L+card_R)·c_part, s+probe_bytes). Mine: multiplies the base cost by (1 + 2·SPILL_WEIGHT·passes), with SPILL_WEIGHT = 10 and no IO byte term and no partition CPU term.
25. Sort spill direction is opposite. Doc: SORT spill = (0, Bytes), i.e. IO only, no extra CPU, spilling all runs. Mine: sort spill adds CPU rows_in·2·ceil(log2(runs))·SPILL_WEIGHT and no IO. The two models put the sort spill cost on opposite axes.
26. No probe-side / cross spill terms. Doc models probe_bytes, n_outer_blocks·inner_bytes for PRODUCT, and MERGE Bytes(L)+Bytes(R). Mine has none of these; cross and merge are folded into the generic join multiplier.

## What actually matches

To be fair about the comparison, these line up:

- Spill decided per operator against a whole per-op budget, ignoring coexistence. Both are optimistic in the same way (only the budget value differs, item 22).
- Bytes only for breakers, zero otherwise. Mine computes a working set only for aggregate, join, and sort. Conceptual match.
- The two array terms. Doc GROUP NextPow2(card·1.5)·8 matches my next_power_of_two(groups·1.5)·8, and doc BUILD PtrTable(card_L)·8 matches my next_power_of_two(build·2.0)·8 in form, assuming PtrTable(n)=NextPow2(n·2.0). Only the row-count source differs.
- Aggregate state bytes appear in both (aggstate in the doc, aggregate_state_bytes in mine).

The headline: the doc is a full absolute-time CPU-plus-IO model with calibrated constants and role-split operators, whereas my plan_cost is a single-number relative-work model that folds spill into one multiplier and is consumed only as a ratio. The footprint (Bytes) formulas are the closest part; the CpuWork and the plan-total/time parts are where they diverge most.