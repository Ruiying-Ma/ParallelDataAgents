Grounded constants I'll use (v1.5.2): aggregate HT ht_entry_t = 8 B, LOAD_FACTOR = 1.5, capacity = NextPow2(rows×1.5) (aggregate_hashtable.hpp:57, .cpp:202); join HT pointer entry = 8 B, DEFAULT_LOAD_FACTOR = 2.0 (join_hashtable.hpp:408), build row adds an 8‑B next‑pointer (pointer_offset); row layout = flag_width (validity) + data_width with variable types stored as a pointer into a per‑row heap (tuple_data_layout.hpp).

What the quantity means

peak_spillable_footprint = the maximum over execution time of the total buffer‑managed (can_destroy=false) intermediate bytes resident at once. A priori we estimate it from the plan + statistics (no execution). It has three parts: which operators materialize, how many bytes each holds, and which are resident simultaneously.

Step-by-step pseudocode

peak_spillable_footprint(query):
    plan  = bind_and_optimize(query)          # a priori: EXPLAIN — plans, does NOT execute
    stats = catalog_stats(db)                 # row counts, NDV/HLL, avg varchar length (computed once)

    # (A) which operators hold spillable data = pipeline breakers
    breakers = [op in plan if op.type in
                { HASH_GROUP_BY, HASH_JOIN(build side), ORDER_BY, WINDOW,
                  CTE/RECURSIVE_CTE materialize, generic ColumnDataCollection materialize }]

    for b in breakers:
        b.bytes = operator_bytes(b, stats)

    # (B) combine over the pipeline schedule -> the PEAK (not necessarily the sum)
    return peak_over_time(plan, breakers)      # default safe bound = sum(b.bytes)

(A) per-operator bytes — the core

operator_bytes(op, stats):
    rows = est_retained_rows(op, stats)        # see table below  (THE dominant unknown)
    w    = row_width(op.retained_columns)      # bytes per materialized row
    switch op.type:

      HASH_GROUP_BY:
        # data: one row per group in a TupleDataCollection + a pointer array
        state = sum(agg.state_size for agg in op.aggregates)   # count=8, sum=8, avg=16, stddev≈24,
                                                               # string_agg/list=8+heap, approx_cdistinct≈HLL(KBs)
        row_bytes = flag_width(op.key_cols + op.aggregates)    # validity ≈ ceil(ncols/8)
                  + data_width(op.key_cols) + state + 8        # +8 = stored hash
        data      = rows * row_bytes                           # rows = NDV(group keys)
        table     = NextPow2(rows * 1.5) * 8                   # ht_entry_t=8, LOAD_FACTOR=1.5

        # exact COUNT/SUM/AVG(DISTINCT x): NOT a fixed per-group state. DuckDB
        # dedupes via a SEPARATE hash table keyed by (group_keys, x), so its
        # footprint scales with distinct (group,x) PAIRS, not with #groups.
        # (approx_count_distinct is excluded — its HLL sketch is in `state`.)
        distinct = 0
        for agg in op.aggregates if agg.distinct and not agg.is_approx:
            pairs      = est_distinct_pairs(op.key_cols, agg.arg_cols, stats)
                         # distinct (group,x) combos; use a joint NDV if available,
                         # else min(NDV(keys)*NDV(x), input_rows) — avoid the plain
                         # product, which overcounts when x correlates with the keys.
            drow_bytes = flag_width(op.key_cols + agg.arg_cols)
                       + data_width(op.key_cols) + data_width(agg.arg_cols) + 8   # +8 = stored hash
            distinct  += pairs * drow_bytes + NextPow2(pairs * 1.5) * 8           # side data + its pointer array

        return data + table + distinct

      HASH_JOIN (build side only):
        row_bytes = flag_width(build_cols)
                  + data_width(join_keys + build_payload_cols) + 8(hash) + 8(next ptr)
        data      = rows * row_bytes                           # rows = build-side cardinality
        table     = PointerTableCapacity(rows) * 8             # ~ NextPow2(rows*2.0)*8, LOAD_FACTOR=2.0
        return data + table

      ORDER_BY:  # external sort materializes ALL input rows into runs
        row_bytes = data_width(sort_keys) + data_width(payload_cols) + small_overhead
        return rows * row_bytes                                # rows = input cardinality

      WINDOW:    # same substrate as sort (HashedSort/SortedRun)
        return rows * (data_width(partition+order keys) + data_width(payload_cols))

      CTE / ColumnDataCollection:   # columnar, no hash table
        return rows * sum(physical_width(t) for t in op.output_types)

row/type widths (physical, DuckDB)

physical_width(type):
    BOOLEAN,TINYINT      -> 1
    SMALLINT             -> 2
    INT, DATE, FLOAT     -> 4
    BIGINT,DOUBLE,TIME,TIMESTAMP,hash,pointer -> 8
    HUGEINT, UUID        -> 16
    DECIMAL              -> 2 / 4 / 8 / 16   (by precision)
    VARCHAR, BLOB        -> 16               (inline string_t)
                          + max(0, avg_len - 12)   # heap bytes only if string > 12 B

row_width(cols)   = flag_width(cols) + sum(physical_width(c.type) for c in cols)
flag_width(cols)  ≈ ceil(len(cols)/8)   # validity bitmap, plus a little alignment

est_retained_rows — the a-priori input per operator

┌───────────────────┬────────────────────────┬───────────────────────────────────────────────────────────┐
│     operator      │    retained_rows =     │                      a-priori source                      │
├───────────────────┼────────────────────────┼───────────────────────────────────────────────────────────┤
│ GROUP BY          │ # distinct group keys  │ EXPLAIN est, or APPROX_COUNT_DISTINCT/HLL on the fixed DB │
├───────────────────┼────────────────────────┼───────────────────────────────────────────────────────────┤
│ hash join (build) │ build-side cardinality │ base-table row count, or EXPLAIN est of the build subtree │
├───────────────────┼────────────────────────┼───────────────────────────────────────────────────────────┤
│ ORDER BY / window │ input cardinality      │ EXPLAIN est of the child                                  │
├───────────────────┼────────────────────────┼───────────────────────────────────────────────────────────┤
│ CTE materialize   │ CTE result cardinality │ EXPLAIN est                                               │
└───────────────────┴────────────────────────┴───────────────────────────────────────────────────────────┘

(B) combine into the peak

peak_over_time(plan, breakers):
    # A breaker's bytes are resident from when its sink pipeline finishes building
    # until the pipeline that SOURCES from it has fully consumed it.
    # Two breakers coexist if their [build_end, consumed_end) lifetimes overlap.

    # DEFAULT (safe upper bound): assume all coexist
    return sum(b.bytes for b in breakers)

    # REFINEMENT (tighter): from the pipeline dependency graph,
    #   - a left-deep chain of join builds feeding a final aggregate all coexist
    #     at the moment the aggregate finishes building  -> SUM those
    #   - a top-level ORDER_BY whose input pipeline's join HTs are freed before the
    #     sort holds -> that sort does NOT add to the joins' peak
    # peak = max over pipeline "moments" of sum(bytes of breakers live at that moment)

Then the a-priori spill test

will_spill(query) ⇔ peak_spillable_footprint(query) > c * memory_limit
    c ≈ 0.65 (aggregate) … 0.8 (join / sort)     # calibrate once for your fixed config

Where the error lives (be honest)

1. retained_rows — the optimizer's cardinality/NDV estimate. This dominates; it's exact for a base-table build side or a well-estimated group count, and can be badly off for correlated predicates / deep joins.
2. variable-width columns — avg_len for VARCHAR; negligible for numeric/date schemas (typical TPC‑DS).
3. the constants c, load factors, agg-state sizes, flag bytes — small and fixed for your config → fold them into a single calibrated c instead of trusting the raw multipliers.

Worked micro-example

SELECT k, sum(v) FROM t GROUP BY k, t has 100M rows, NDV(k)=2M, k INT, v BIGINT:
- rows = 2,000,000 (groups)
- row_bytes = flag(≈1) + data_width(k:4) + state(sum:8) + hash(8) ≈ 21 → round ~24
- data = 2e6 × 24 ≈ 48 MB
- table = NextPow2(2e6 × 1.5)=4,194,304 × 8 ≈ 32 MB
- footprint ≈ 80 MB, single breaker → peak ≈ 80 MB. Spills iff 80MB > c·memory_limit (e.g. with memory_limit=100MB, c≈0.65 → threshold 65MB → predicted to spill).

Want me to implement this as a function — take a SQL string + a DuckDB connection to the fixed DB, run EXPLAIN, pull retained_rows from the plan estimates (and NDV from the catalog), and return peak_spillable_footprint + will_spill for a calibrated c? I can validate it against actual duckdb_temporary_files() on your sample DBs.



================================================================

Yes — and the right general quantity is the maximum-weight antichain of a "freed-before-allocated" precedence over breakers. That's provably a safe over-estimate (never below the true peak) yet strictly tighter than the plain sum. Below is the model, the algorithm as a linear tree-DP, and why it's correct.

Model (conservative lifetimes)

A breaker B's spillable state is resident from when its build starts to when its consumer finishes reading it. Two facts from DuckDB's execution:

1. A breaker coexists with the inputs it is currently consuming. While B builds/probes, the child breaker(s) feeding B are still resident → B + its direct child breakers coexist.
2. A breaker does NOT coexist with breakers ≥2 steps below it on the consume chain: a grandchild is freed once the child is built, which happens before B builds. This is the tightening.
3. Independent subtrees can build concurrently (threads>1) → they do coexist. So "independent" ≠ "disjoint in time" — those must still be summed. The only guaranteed disjointness comes from consume-chain depth, not from branching.

Formally: X ≺ Y ("X definitely freed before Y allocated") iff Y consumes X through at least one intermediate breaker. True peak = max over time of the sum of simultaneously-resident breakers ⊆ some antichain of ≺ ⟹ peak ≤ max-weight antichain ≤ Σ all (the sum is the special case where ≺ is empty).

Algorithm — linear DP on the plan tree

Weight w(v) = the peak bytes of operator v (0 for streaming/scan; the earlier operator_bytes for a breaker). Compute two values bottom-up:

- carry(v) = spillable bytes still resident while v's parent consumes v's output.
- peak(v)  = max spillable bytes resident at any moment within v's subtree (the answer at the root).

peak_over_time(plan):
    return PEAK(root)

# returns (peak, carry)
def visit(v):
    children = input_operators(v)          # 1 for agg/sort/window/cte; 2 for hash join; 0 for scan
    cp = [visit(c) for c in children]      # list of (peak_c, carry_c)
    peaks  = [p for (p,_) in cp]
    carries= [c for (_,c) in cp]

    # (1) moment when children are being BUILT
    if THREADS > 1:                        # independent builds can overlap -> peaks can align
        build_phase = sum(peaks)
    else:                                  # threads == 1: one child builds at a time
        build_phase = max( peaks[i] + sum(carries[:i]+carries[i+1:]) for i in range(len(children)) , default=0)

    # (2) moment when v itself executes: v resident + the inputs it consumes
    v_phase = w(v) + sum(carries)          # safe: assume all input carries resident at v's moment

    peak_v  = max([build_phase, v_phase] + [0])

    # what remains resident for v's PARENT:
    if is_breaker(v):   carry_v = w(v)              # only v's state persists; descendants freed
    elif is_streaming_single_child(v): carry_v = carries[0]   # filter/project pass-through
    else:               carry_v = 0                 # scan / leaf
    return (peak_v, carry_v)

- is_breaker: HASH_GROUP_BY, HASH_JOIN (its build HT), ORDER_BY, WINDOW, CTE/ColumnDataCollection materialize.
- Complexity O(#operators), single post-order pass.

Why it's safe and tighter

- Safe (never underestimates): every set of breakers simultaneously resident in the real run is pairwise-coexisting → an antichain → its weight ≤ what the DP takes as the max at the relevant node. The two phase terms cover the only two kinds of "moment" (children building; the node executing), and each uses the worst-case resident set for its thread mode.
- Tighter than sum: it never sums breakers that are ≺-ordered (≥2 apart on a consume chain), because a grandchild's weight is dropped from carry once its parent breaker is built.
- Reduces to sum exactly when every breaker can coexist with every other (all incomparable) — e.g., a shallow bushy tree of independent builds.

Worked examples

Chain of 3 aggregates scan→agg1→agg2→agg3:
carry: agg1=w1, agg2=w2, agg3=w3
peak(agg2 moment)=w1+w2 ;  peak(agg3 moment)=w2+w3
peak = max(w1+w2, w2+w3)          # < w1+w2+w3  → tighter, and safe (agg1 freed before agg3 builds)

Two independent aggregates under UNION ALL union(agg_a, agg_b):
threads>1: build_phase = w_a + w_b   → peak = w_a+w_b   (NOT max! independent ≠ disjoint)
This is the important correction to the "group→max" idea: independent branches build concurrently, so they sum. max across groups is valid only when a genuine dependency forces one group entirely after another (i.e., the groups are separated by an intermediate breaker on the consume chain) — which is exactly what the DP's carry-dropping captures automatically.

N-join feeding an aggregate (left-deep): each join HT is the direct input of the next, and the final aggregate consumes the top join; at the top moment all HTs + agg carries are resident → the DP yields ≈ the full sum (correctly, since they all coexist).

On your "group, sum-within, max-across" formulation

It's the right shape but with two fixes to stay safe:
1. Groups must be guaranteed-sequential phases (separated by an intermediate breaker), not independent branches — independent branches coexist and must be summed.
2. Within a chain-group, don't sum the whole chain — only consecutive breakers coexist, so it's max over sliding depth-2 windows (what the DP computes), else you're as loose as the plain sum.

So: the DP above is your "sum the ones that coexist, max over the ones that can't," done exactly and safely from the plan's consume-chain structure — with the crucial caveat that concurrency (threads>1) forces independent builds into the sum side.