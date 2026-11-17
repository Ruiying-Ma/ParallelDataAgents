# Rewrite benchmark

## correlated_pairs 

Setup: worker4 (e2-highmem-4); duckloop wrap_pool_pertable; correlated_pairs sf100;
`memory_limit=24GB, threads=4`; **no top_k** (all queries run on both passes);
3 cold-cache runs/script. Samples: small 58 MB, large 388 MB.
Per-pass time = batch exec time from `duckloop_events.jsonl`.

**noprefix traces**

| script | pass | run1 (s) | run2 (s) | run3 (s) | avg (s) | #queries |
| --- | --- | --- | --- | --- | --- | --- |
| [24.py](correlated_pairs/correlated_pairs_vanilla_cmpr_budg_duckloop_wrap_pool_sf100_gpt-5.6-sol_260822_002725/24.py) | small | 0.544 | 0.501 | 0.533 | 0.526 | 76 |
| [24_rewrite_0.py](correlated_pairs/correlated_pairs_vanilla_cmpr_budg_duckloop_wrap_pool_sf100_gpt-5.6-sol_260822_002725/24_rewrite_0.py) | small | 0.215 | 0.168 | 0.257 | 0.213 | 8 |
| [24.py](correlated_pairs/correlated_pairs_vanilla_cmpr_budg_duckloop_wrap_pool_sf100_gpt-5.6-sol_260822_002725/24.py) | large | 1.705 | 1.990 | 2.113 | 1.936 | 76 |
| [24_rewrite_0.py](correlated_pairs/correlated_pairs_vanilla_cmpr_budg_duckloop_wrap_pool_sf100_gpt-5.6-sol_260822_002725/24_rewrite_0.py) | large | 1.500 | 1.479 | 1.527 | 1.502 | 8 |
| --- | --- | --- | --- | --- | --- | --- |
| [32.py](correlated_pairs/correlated_pairs_vanilla_cmpr_budg_duckloop_wrap_pool_sf100_gpt-5.6-sol_260822_002725/32.py) | small | 1.600 | 1.705 | 1.600 | 1.635 | 210 |
| [32_rewrite_0.py](correlated_pairs/correlated_pairs_vanilla_cmpr_budg_duckloop_wrap_pool_sf100_gpt-5.6-sol_260822_002725/32_rewrite_0.py) | small | 0.447 | 0.409 | 0.564 | 0.474 | 16 |
| [32.py](correlated_pairs/correlated_pairs_vanilla_cmpr_budg_duckloop_wrap_pool_sf100_gpt-5.6-sol_260822_002725/32.py) | large | 11.961 | 11.640 | 11.549 | 11.717 | 210 |
| [32_rewrite_0.py](correlated_pairs/correlated_pairs_vanilla_cmpr_budg_duckloop_wrap_pool_sf100_gpt-5.6-sol_260822_002725/32_rewrite_0.py) | large | 2.615 | 2.448 | 2.428 | 2.497 | 16 |

## fd_hard

Setup: worker1 (e2-highmem-4); duckloop wrap_pool; fd_hard sf100;
`memory_limit=24GB, threads=4` (probe-verified: threads=4, 22.3 GiB = 24 GB); **no top_k**;
3 cold-cache runs/script. Samples: small 82 MB, large 287 MB.
Per-pass time = prefix materialization + batch exec from `duckloop_events.jsonl`.

**noprefix traces**

| script | pass | run1 (s) | run2 (s) | run3 (s) | avg (s) | #queries |
| --- | --- | --- | --- | --- | --- | --- |
| [36.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/36.py) | small | 3.609 | 3.502 | 3.705 | 3.606 | 81 |
| [36_rewrite_0.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/36_rewrite_0.py) | small | 1.719 | 1.578 | 1.568 | 1.622 | 81 |
| [36_rewrite_1.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/36_rewrite_1.py) | small | 1.090 | 1.173 | 1.062 | 1.108 | 1 |
| [36.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/36.py) | large | 23.753 | 23.901 | 23.936 | 23.863 | 81 |
| [36_rewrite_0.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/36_rewrite_0.py) | large | 3.343 | 3.157 | 3.134 | 3.211 | 81 |
| [36_rewrite_1.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/36_rewrite_1.py) | large | 3.348 | 3.235 | 2.973 | 3.185 | 1 |

> [36_rewrite_0.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/36_rewrite_0.py): materialization time: ~1.4 s small, ~2.5 s large; 
> [36_rewrite_1.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/36_rewrite_1.py): inlines the prefix (no separate materialize)

**48 (FD check: group by (d_dow, i_size, {third}), count distinct segment)**

| script | pass | run1 (s) | run2 (s) | run3 (s) | avg (s) | #queries |
| --- | --- | --- | --- | --- | --- | --- |
| [48.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/48.py) | small | 4.537 | 4.404 | 4.376 | 4.439 | 72 |
| [48_rewrite_0.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/48_rewrite_0.py) | small | 1.919 | 2.014 | 2.067 | 2.000 | 72 |
| [48_rewrite_1.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/48_rewrite_1.py) | small | 1.957 | 2.066 | 2.063 | 2.028 | 56 |
| [48.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/48.py) | large | 24.978 | 24.873 | 24.713 | 24.854 | 72 |
| [48_rewrite_0.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/48_rewrite_0.py) | large | 5.073 | 5.238 | 5.111 | 5.141 | 72 |
| [48_rewrite_1.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/48_rewrite_1.py) | large | 4.984 | 5.275 | 5.026 | 5.095 | 56 |

Totals (avg small+large): 48.py 29.3 s; rewrite_0 7.14 s (~4.1x); rewrite_1 7.12 s (~4.1x).
Both rewrites put the join in `prefix` (materialized once: ~1.4 s small, ~2.6 s large — the
dominant, shared cost). rewrite_1 fuses the 6 candidate hierarchies (22 candidates -> 6 queries,
72 -> 56) but is ~= rewrite_0: materialization dominates, the fused hierarchies are a minority,
and the fine relation R doesn't shrink enough here to beat rewrite_0's per-candidate group-bys.
All identical to 48.py: 72 candidates, all 3 columns, 0 mismatches.

**60 (FD check over PAIRS: group by ({left},{right}), count distinct segment; 741 pairs)**

| script | pass | run1 (s) | run2 (s) | run3 (s) | avg (s) | #queries |
| --- | --- | --- | --- | --- | --- | --- |
| [60.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/60.py) | small | 26.854 | 26.435 | 26.048 | 26.446 | 741 |
| [60_rewrite_0.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/60_rewrite_0.py) | small | 3.803 | 3.748 | 3.837 | 3.796 | 741 |
| [60.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/60.py) | large | 170.147 | 167.503 | 168.401 | 168.684 | 741 |
| [60_rewrite_0.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510/60_rewrite_0.py) | large | 17.063 | 17.019 | 16.972 | 17.018 | 741 |

Totals (avg small+large): 60.py 195.1 s; rewrite_0 20.8 s (~9.4x; small ~7x, large ~9.9x).
Same rule as 48_rewrite_0 (join in `prefix`, materialized once), applied to a 741-pair sweep.
Biggest win yet: at 741 queries the redundant per-pair joins dominate the original, so
materializing the join once removes ~740 of them (mat is only ~0.9 s small, ~1.8 s large).
Identical to 60.py: 741 pairs, all 3 columns, 0 mismatches.




**52 (FD check over within-domain column PAIRS; 393 pairs, minimal per-domain join)** — trial 021356, wrap_pool

| script | pass | run1 (s) | run2 (s) | run3 (s) | avg (s) | #queries |
| --- | --- | --- | --- | --- | --- | --- |
| [52.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_021356/52.py) | small | 3.917 | 3.901 | 3.858 | 3.892 | 393 |
| [52_rewrite_0.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_021356/52_rewrite_0.py) | small | 4.266 | 4.556 | 4.580 | 4.467 | 393 |
| [52.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_021356/52.py) | large | 20.486 | 20.493 | 21.178 | 20.719 | 393 |
| [52_rewrite_0.py](fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_021356/52_rewrite_0.py) | large | 18.780 | 18.788 | 19.494 | 19.021 | 393 |

Totals (avg small+large): 52.py 24.6 s; rewrite_0 23.5 s (~1.05x). Identical: 393 pairs, all 3 cols, 0 mismatches.
rewrite_0 puts all 8 domain joins in `prefix` (WITH d0..d7, each materialized once) and loops per pair
over its domain CTE. But the per-pair join is store_sales ⋈ ONE dimension (cheap PK probe, no fanout), so
hoisting it saves little: materialization (~1.7 s small, ~3 s large) ~cancels the saved re-joins, and both
still do 393 group-by/count-distinct scans over store_sales-sized data. Contrast 60 (9-table join per pair
-> 9.4x): the rewrite's payoff scales with the per-query join cost, and 52's single-dim joins are too cheap.
(An earlier per-domain UNION-over-one-CTE version hung — DuckDB inlined the 91-branch store-domain query
and re-joined; the prefix-with-8-CTEs design avoids that.)






## gender_spending_pattern

Setup: worker5 (e2-highmem-4); duckloop **wrap_pool_pertable**; gsp sf100;
`memory_limit=24GB, threads=4` (probe-verified); **no top_k**; 3 cold-cache runs/script.
Samples: small (pertable100k.rep0) 68 MB, large (pertable1m) 487 MB.
Per-pass = prefix materialization + reservoir-subsample build + batch exec, from events.

**26 (F-vs-M spend distribution over a binary attr; 67 candidates)**

| script | pass | run1 (s) | run2 (s) | run3 (s) | avg (s) | #queries |
| --- | --- | --- | --- | --- | --- | --- |
| [26.py](gender_spending_pattern/gender_spending_pattern_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noprefix_sf100_gpt-5.6-sol_260904_194000/26.py) | small | 2.109 | 2.302 | 2.111 | 2.174 | 67 |
| [26_rewrite_0.py](gender_spending_pattern/gender_spending_pattern_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noprefix_sf100_gpt-5.6-sol_260904_194000/26_rewrite_0.py) | small | 0.959 | 0.857 | 0.958 | 0.925 | 67 |
| [26_rewrite_1.py](gender_spending_pattern/gender_spending_pattern_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noprefix_sf100_gpt-5.6-sol_260904_194000/26_rewrite_1.py) | small | 1.804 | 2.013 | 1.887 | 1.901 | 1 |
| [26.py](gender_spending_pattern/gender_spending_pattern_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noprefix_sf100_gpt-5.6-sol_260904_194000/26.py) | large | 34.063 | 35.143 | 34.008 | 34.405 | 67 |
| [26_rewrite_0.py](gender_spending_pattern/gender_spending_pattern_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noprefix_sf100_gpt-5.6-sol_260904_194000/26_rewrite_0.py) | large | 7.305 | 7.314 | 7.258 | 7.292 | 67 |
| [26_rewrite_1.py](gender_spending_pattern/gender_spending_pattern_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noprefix_sf100_gpt-5.6-sol_260904_194000/26_rewrite_1.py) | large | 12.170 | 12.409 | 12.075 | 12.218 | 1 |

Totals (avg small+large): 26.py 36.6 s; rewrite_0 8.2 s (~4.5x); rewrite_1 14.1 s (~2.6x).
Both rewrites hoist the all_sales join into `prefix` (built once vs 67x). Under pertable,
`prefix` triggers reservoir sub-sampling, so the rewrites run on a 10k/100k sub-sample
(estimates) while 26.py runs the full sample — the materialization (~0.6 s small, ~6.8 s
large) dominates the rewrites. rewrite_0 (per-candidate) BEATS rewrite_1 (fused-into-one):
the fused query's 402 FILTER aggregates cost more than 67 tiny scans of the sub-sample, and
scan-fusion saves nothing when the sub-sample is already tiny.

Correctness: logic validated EXACT on full data (sf1) for both rewrites (67/67 vs 26.py).
Under pertable the two rewrites agree on group_count (67/67) but avg_diff differs by
reservoir-sampling noise (independent sub-samples; max ~1.3, mean ~0.36 pct-points).


tradeoff:
- group-by ≈ #candidates × c_scan
- fused ≈ c_scan + #distinct_filters × c_filter
- Fusion wins when the scans it saves beat the filter work it adds: (#candidates − 1) × c_scan   >   #distinct_filters × c_filter
    - c_scan ≫ c_filter (expensive scan — big data, or a costly join to produce each row) → fuse. Fusion wins even if #distinct_filters > #candidates.
    - c_scan ≈ c_filter (a row costs about as much to read as one filter costs to evaluate) → then it reduces to your comparison: #candidates vs #distinct_filters.
    - c_scan ≪ c_filter (cheap scan — small/materialized/sub-sampled input) → don't fuse; the per-row #distinct_filters term dominates. (This was pertable 26.)
    - assume: c_filter = 10 x c_scan (some benchmarking results)
    - so, when to use rewrite rules that transfer group-by low-NDV cols into agg() with filter?
        - (#candidates - 1) / #distinct filters > 1/10 
        - E.g., sweep heavily over agg functions with a few fixed binning strategies


    
**26_test (fusion-wins probe: sweep the AGGREGATE, not the filter; 112 candidates, 2 distinct filters)**

112 candidates = 14 measures x 8 aggs {SUM,AVG,MIN,MAX,COUNT,STDDEV_POP,VAR_POP,MEDIAN};
only 2 distinct filters (gender='F','M'), shared by all. worker5, wrap_pool_pertable, gsp sf100,
24GB/4 threads, no top_k, cold cache, 3 runs. mat+batch per pass.

| script | pass | run1 (s) | run2 (s) | run3 (s) | avg (s) | #queries |
| --- | --- | --- | --- | --- | --- | --- |
| [26_test.py](gender_spending_pattern/gender_spending_pattern_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noprefix_sf100_gpt-5.6-sol_260904_194000/26_test.py) | small | 5.364 | 5.740 | 5.333 | 5.479 | 112 |
| [26_test_rewrite_0.py](gender_spending_pattern/gender_spending_pattern_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noprefix_sf100_gpt-5.6-sol_260904_194000/26_test_rewrite_0.py) | small | 0.951 | 0.943 | 0.965 | 0.953 | 112 |
| [26_test_rewrite_1.py](gender_spending_pattern/gender_spending_pattern_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noprefix_sf100_gpt-5.6-sol_260904_194000/26_test_rewrite_1.py) | small | 1.598 | 1.700 | 1.433 | 1.577 | 1 |
| [26_test.py](gender_spending_pattern/gender_spending_pattern_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noprefix_sf100_gpt-5.6-sol_260904_194000/26_test.py) | large | 86.599 | 91.040 | 89.151 | 88.930 | 112 |
| [26_test_rewrite_0.py](gender_spending_pattern/gender_spending_pattern_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noprefix_sf100_gpt-5.6-sol_260904_194000/26_test_rewrite_0.py) | large | 10.217 | 10.727 | 11.208 | 10.717 | 112 |
| [26_test_rewrite_1.py](gender_spending_pattern/gender_spending_pattern_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noprefix_sf100_gpt-5.6-sol_260904_194000/26_test_rewrite_1.py) | large | 15.084 | 15.197 | 16.746 | 15.675 | 1 |

Totals (avg small+large): 26_test.py 94.4 s; rewrite_0 11.7 s (~8.1x); rewrite_1 17.3 s (~5.5x).
Doubling to 112 candidates (D still 2) made the outcome CLEARER, and it overturns my
"aggregate cost cancels" claim: FUSION LOST. per-candidate-with-prefix (rewrite_0, 11.7 s) beats
the fused single query (rewrite_1, 17.3 s) by ~1.5x. Both crush the original (94.4 s) by hoisting
the all_sales join into `prefix` (materialize once).

Why fusion loses (the aggregate cost does NOT cancel): both do the same TOTAL aggregate
updates (224 aggregate-columns x rows), but rewrite_0 runs them as 112 lean sequential scans (2
aggregates each, tight/vectorized), while rewrite_1 packs all 224 states into ONE ungrouped-
aggregate operator. That single fat operator is slower per row: it maintains 224 accumulators
at once over 56 distinct columns, and 84 of them are HOLISTIC (MEDIAN/STDDEV_POP/VAR_POP) that
buffer/sort data -- 84 buffers live simultaneously vs one-at-a-time in the sweep. Plus the 112-
way UNION ALL final assembly. The one scan fusion saves is cheap (small materialized CTE), so it
doesn't pay for the fat-operator overhead. Corrected rule: fusion wins ONLY when the fused-in
aggregates are cheap, few-column, and ideally same-column/same-filter (CSE'd, near-free) AND the
scans it saves are expensive (large un-materialized base). Many columns or holistic aggregates
re-introduce real per-aggregate cost -> fuse conservatively.

Correctness: rewrite_0 and rewrite_1 both return 112 rows and agree on SUM/AVG/COUNT; holistic
aggregates (MEDIAN/MAX/VAR/STDDEV) differ by pertable reservoir sub-sample noise (max |pct_diff
diff| 66.7% on coarse-integer medians e.g. vehicle_count median 1<->2; mean 1.65%) -- inherent to
pertable, not a fusion bug. The original returned only 107 rows (5 candidates' independent sub-
samples gave a null/degenerate metric and were dropped) -- a no-prefix pertable baseline artifact.
(Note: 26_test / 26_test_rewrite_0 use `agg() FILTER (...)`; duckloop's autofix wrongly rewrites
that to `agg() AS FILTER (...)` -> the benchmark disabled autofix. Framework bug.)



## trend_diagnosis
- enlarge the sample database / the sample CTE

## dbt optimization
- DAGSmith: https://arxiv.org/pdf/2608.22551
    - they only improve pipeline exeuction time; optimization time is not considered (which involve LLMs and ML tuning, can be slow)
    - two of the objectives (refactoring R and materialization M) incurs the biggest reduction in latency (see Table 3)

## jinja interface
- hold up for now

## materialization
- principle ways of doing it: pull up placeholders in the unoptimized logical plans, and materialize the bottom part

## rewrite and fusing
- what are the cost drop come from
    - optimzation oveheads
    - conn overheads
    - caching
    - column store
    - #scans???
    - marialziation
    - i..e, a better cost model


---

## Plan-based MQO pipeline (waddle extension) — full benchmark

The **automatic** pull-up pipeline: `waddle_serialize_plan_json` (inline CTEs + GET-widening) →
`cluster_shapes` + `pullup.taint_tree` → `waddle_materialize_pulled` (build the invariant prefix
ONCE) → `waddle_splice_pulled` (each candidate reads the prefix). No hand-written rewrites; the
prefix is discovered from the unoptimized logical plan, not authored. Correctness is checked
per-candidate against the baseline (symmetric `EXCEPT ALL`, float-tolerant).

Setup: **exactly the results.md settings** per task (worker/sample/`memory_limit=24GB, threads=4`,
no top_k). Method = the 60.py method: **1 cold run** each, **fresh copy of the cached sample per
run**, candidates executed **one-by-one**.
- BASELINE = render each candidate query and run it (no duckloop batching, no sub-sampling).
- PIPELINE = materialize prefix once + splice each candidate.
- Prefix lands in a WRITABLE COPY of the sample (the INMEM_PREFIX_PLAN.md attach layout is NOT used).
Workers: fd_hard = parallel-worker-1; correlated_pairs = parallel-worker-4; gsp = parallel-worker-5
(each runs a `duckdb==1.5.2` venv `~/mqo_env` since the worker's pip duckdb is 1.3.1). Harness =
`rewrite_rules/pipeline_test.py`. NOTE the baselines here are NOT the duckloop numbers above (fresh
per-query, no batching), so compare baseline-vs-pipeline WITHIN this table, not across tables.

**pipeline exec = materialize(once) + splice-loop;  speedup = baseline / exec**

| script | size | #cand | baseline (s) | pipeline exec (s) | speedup | correctness |
| --- | --- | --- | --- | --- | --- | --- |
| fd_hard 36 | small | 81  | 8.91   | 3.80  | 2.3x | 81/81 exact |
| fd_hard 36 | large | 81  | 31.66  | 9.23  | 3.4x | exact |
| fd_hard 48 | small | 72  | 7.45   | 3.08  | 2.4x | 72/72 exact |
| fd_hard 48 | large | 72  | 29.23  | 10.00 | 2.9x | exact |
| fd_hard 60 | small | 741 | 69.55  | 37.11 | 1.9x | 741/741 exact |
| fd_hard 60 | large | 741 | 276.72 | 69.64 | 4.0x | exact |
| fd_hard 52 | small | 393 | 5.55   | 9.48  | 0.6x | 393/393 exact |
| fd_hard 52 | large | 393 | 18.93  | 25.17 | 0.8x | exact |
| gsp 26      | small | 67  | 4.01   | 9.26  | 0.4x | 67/67 (float tol) |
| gsp 26      | large | 67  | 55.71  | 64.32 | 0.9x | (float tol) |
| gsp 26_test | small | 112 | 5.89   | 2.68  | 2.2x | 112/112 (float tol) |
| gsp 26_test | large | 112 | 78.74  | 8.59  | **9.2x** | (float tol) |
| corr_pairs 24 | both | 76  | — | — | FAILED | no invariant prefix |
| corr_pairs 32 | both | 210 | — | — | FAILED | no invariant prefix |

**Pipeline time breakdown (large samples): plan-manipulation overhead vs data work**

| script (large) | materialize x1 (s) | splice.execute (s) | DATA WORK (s) | PLAN-MANIP (s) |
| --- | --- | --- | --- | --- |
| 36      | 5.63 | ~3.6  | 8.30  | 0.62 |
| 48      | 6.79 | ~3.2  | 9.26  | 0.49 |
| 60      | 2.49 | 50.9  | 53.38 | 10.59  (serialize 7.2) |
| 52      | 3.17 | ~19   | 22.12 | 1.72 |
| 26      | 6.79 | 52.2  | 58.99 | 4.62 |
| 26_test | 2.57 | 3.92  | 6.49  | 1.71 |

PLAN-MANIP = serialize + deserialize + pullup + splice-surgery + optimize (data-independent, per
candidate). DATA WORK = materialize.execute + splice.execute (the actual scans/joins/aggregates).

### Findings

**Correctness: 0 mismatches across all 12 runs.** fd_hard is BIT-EXACT (wrap_pool, no sub-sampling);
gsp is within float tolerance (pertable reservoir noise on holistic aggregates — inherent to
pertable, not the pipeline).

**Wins (5/8 scripts) and they SCALE WITH SAMPLE SIZE** — larger data makes the shared join more
expensive, so materializing it once pays more: 26_test large **9.2x**, 60 large **4.0x**, 36 large
3.4x, 48 large 2.9x. The win is driven by DATA WORK: e.g. 60 baseline re-does the 9-table join 741x
(276s), the pipeline builds it once (2.5s) then does cheap prefix scans.

**Losses (2 scripts) — exactly as predicted:**
- **52** (0.6-0.8x): the shared join is store_sales x ONE dimension — a cheap PK probe, so
  materializing it saves less than it costs (matches 52's ~1.05x hand-rewrite note above).
- **26** (0.4-0.9x): cheap all_sales join + WIDE 30-col prefix -> re-scanning the prefix ~= re-joining.
  26's 2x above is reservoir SUB-SAMPLING of the prefix (approximate), which this exact pipeline
  does not do. On an exact basis, join-sharing on 26 is a wash.

**Failures (24, 32): correctly report `no invariant prefix`.** Unlike 60 (same tables, different
COLUMNS — fixed by GET-widening), correlated_pairs candidates scan DIFFERENT tables (`FROM {table}`
is inside the hole: mail_order vs online_order vs ...), so there is genuinely no shared join to
materialize. True structural mismatch, not a bug.

**Rule of thumb confirmed:** exact prefix materialization WINS when the shared join is EXPENSIVE
(deep/multi-table), independent of prefix width; it LOSES when the join is cheap (single-dim probe,
or already-tiny sample). The remaining ceiling on the wins is our own per-candidate plan-manipulation
overhead (serialize dominates at high candidate counts, e.g. 60's 741 candidates -> 10.6s); killing
the serialize/deserialize round-trip would lift 60 toward ~6x.




## rewrite rules
Rule 1 — filter_split

What: a FILTER whose condition is A AND B, with A invariant and B varying, splits into a lower FILTER[A] (invariant) and an upper FILTER[B] (varying).
Why valid: WHERE A AND B = WHERE A then WHERE B. AND-conditions apply separately, in any order.
Example:
FILTER[ gender IN ('F','M')  AND  x <= $c ]
  →  FILTER[ x <= $c ]            (varying, on top)
       FILTER[ gender IN ('F','M') ]   (invariant → joins the prefix)

Rule 2 — projection_split (our addition; the rest mirror DuckDB's FilterPullup)

What: a PROJECTION that outputs some invariant columns and some varying ones splits in two. The lower projection keeps the invariant columns plus every column the varying expressions read. The upper projection computes the varying columns and passes the rest through.
Why valid: computing columns can be staged — expose raw inputs below, compute the varying part above. Output is identical.
Example (this is the 26.py one):
PROJECTION[ gender, net_paid, (x <= $c)::INT AS attr ]
  →  PROJECTION[ gender, net_paid, (x<=$c)::INT AS attr ]   (varying, on top)
       PROJECTION[ gender, net_paid, x ]                     (invariant → prefix)
Note the lower projection keeps x (the varying expr needs it) but drops cat — that's the tighter prefix.

---

Moves (each lifts a varying FILTER; the operator it passed joins the prefix)

Rule 3 — pullup_filter

What: an invariant FILTER sitting on top of a varying FILTER → swap them.
Why valid: two stacked filters commute: σP(σQ x) = σQ(σP x).
Example:
FILTER[ gender=... ]        (invariant)
  FILTER[ x <= $c ]         (varying)
  →  FILTER[ x <= $c ]
       FILTER[ gender=... ]     (now at the bottom → prefix)

Rule 4 — pullup_projection

What: a varying FILTER directly below a PROJECTION → lift the filter above the projection.
Guard: every column the filter tests must still be output by the projection (else, after moving up, the filter has nothing to read).
Why valid: filter-then-project = project-then-filter, provided the tested columns survive the projection.
Example:
PROJECTION[ gender, x ]
  FILTER[ x <= $c ]
  →  FILTER[ x <= $c ]            (x is still output above, so legal)
       PROJECTION[ gender, x ]       (→ prefix)
If the projection dropped x (PROJECTION[gender]), the rule does not fire.

Rule 5 — pullup_from_left

What: a varying FILTER on a join input → lift it above the join.
Side rule: on the left input — always allowed. On the right input — only if the join is INNER.
Why the restriction: in LEFT/SEMI/ANTI joins the right side is null-producing. Filtering it before the join changes which left rows find a match (and get NULL-extended); filtering after would drop those rows instead — different results. The left (preserved) side is always safe. INNER joins are symmetric, so either side lifts.
Example:
JOIN( FILTER[ x <= $c ] over S ,  D )
  →  FILTER[ x <= $c ]
       JOIN( S, D )                 (the whole join → prefix)

Rule 6 — pullup_both_side

What: a varying FILTER on either input of a CROSS_PRODUCT → lift it above.
Why valid: a cross product matches on nothing, and the filter touches only its own side's columns, so filter-then-cross = cross-then-filter. No guard needed.
Example:
CROSS( FILTER[ x <= $c ] over A ,  B )
  →  FILTER[ x <= $c ]  over  CROSS( A, B )

Rule 7 — pullup_set_operation

What: a set op (UNION/EXCEPT/INTERSECT) with the same varying FILTER on both branches → lift that one filter above the set op.
Why "same, both sides": a filter distributes over a union only when applied equally to every branch: (σP A) ∪ (σP B) = σP(A ∪ B). If the filters differ, or only one branch has it, you cannot merge.
Example:
UNION( FILTER[ x<=$c ] over A ,  FILTER[ x<=$c ] over B )
  →  FILTER[ x<=$c ]  over  UNION( A, B )

Rule 8 — inner_join_to_filter

What: an INNER join whose condition itself varies → rewrite as FILTER[condition] over a CROSS_PRODUCT of the two inputs. INNER only.
Why valid: A INNER JOIN B ON cond = σ_cond(A × B). (This identity fails for outer joins, hence INNER-only.)
Why useful: it converts a varying join into an invariant cross product + a varying filter; then Rule 6 lifts that filter, leaving the cross product in the prefix.
Example:
JOIN[ a.k = b.k + $c ]           (varying condition)
  →  FILTER[ a.k = b.k + $c ]
       CROSS( A, B )             (then Rule 6 lifts the filter → CROSS joins prefix)

---

The hard stop — aggregates

If the varying part sits inside an AGGREGATE (e.g. SUM over a varying expression, or GROUP BY a varying key), there is no rule to pull it out — aggregates cannot be pulled up. The prefix simply stops just below that aggregate.

In 26.py this matters: the top SUM(net_paid) ... GROUP BY attr groups by the varying attr, so the prefix can never rise above that aggregate — which is fine, because the shared join+filter live well below it.

---

How they run together

annotate  → mark each node varying / invariant
pull_up   → apply rules 1–8 repeatedly to a fixpoint   ← this is what the current cut-path skips
prefixes  → the biggest invariant block(s) that sink to the bottom
To use rules 1–8 in the splice, the restructured plan (with these splits/moves applied) has to be written back into the plan JSON — that's the next piece of work.