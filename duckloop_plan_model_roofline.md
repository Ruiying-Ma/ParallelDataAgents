# plan_cost as a work-count model (roofline-style framework)

This expresses the current `plan_cost`
(`duckloop_variants/loop_sample_db/wrap/_plan_cost.py`) in the
`WorkCount` / `Bytes` / spill / `PlanEstimate` decomposition. The `WorkCount`
and `Bytes` functions match the code exactly. The spill combination deviates
from the requested `max(N_cpu, w·N_io)` template in three ways, listed at the
end — the code charges spill as extra **CPU** work and combines operators by a
plain **sum**.

## Preliminaries

```
w   = 10                      # spill amplification weight (SPILL_WEIGHT)
M   = memory_limit / threads  # per-thread byte budget

# per-column statistics, precomputed once (no execution):
NDV(col)    = distinct values of col            # default 1
width(cols) = Σ byte_width(c) for c in cols     # default 8 per column

# helpers
validity(k)      = ceil(k / 8)                   # k = #columns, ≥ 1 byte
next_pow2(x)     = smallest power of two ≥ x
hash_array(n, f) = next_pow2(n * f) * 8          # 8-byte slots, load factor f
state(aggs)      = Σ per aggregate: count 8, sum 16, avg 16, min/max 8,
                   stddev 24, approx_count_distinct ~12000,
                   exact COUNT(DISTINCT) 0        # handled by distinct term

# cardinalities from the plan (EXPLAIN estimated rows)
card_in(o) = rows entering o
card_L(o)  = smaller join input  (build side)
card_R(o)  = larger  join input  (probe side)
```

## Operator classes and roles

```
function CostClass(o, role):
    if o in {scan, filter, project, limit, top_n, ungrouped_agg,
             perfect_hash_group_by, streaming_window}:   return STREAM
    if o in {hash_group_by, distinct}:                   return GROUP     # role = SINK
    if o in {hash_join, merge_join, nl_join, cross, ie_join}:
        return (BUILD if role == SINK else PROBE)                        # two roles
    if o in {order_by, window}:                          return SORT      # role = SINK

# a hash join emits two (operator, role) pairs: (o, SINK)→BUILD and (o, PROBE).
# every other operator emits one pair with role = SINK.
```

## CPU work-count of one operator (all per-tuple constants = 1)

```
function WorkCount(o, role):
    switch CostClass(o, role):
      STREAM:  return card_in(o)                       # one unit per row
      GROUP:   return card_in(o)                       # scan input once to hash
      BUILD:   return card_L(o)                        # build the hash table
      PROBE:   return card_R(o)                        # probe it
      SORT:    return card_in(o) * log2(card_in(o))    # n log n comparisons
```

## Spillable footprint of one operator (breakers only; 0 otherwise)

```
function Bytes(o):
    switch CostClass(o, SINK):

      GROUP:
        groups = max( min( ∏ NDV(k) for k in group_keys(o), card_in(o) ), 1 )
        if o has COUNT(DISTINCT x):
            distinct = min( NDV(x), card_in(o)/groups ) * width(x)
        else:
            distinct = 0
        per_group = validity(#group_keys + #aggs)
                  + width(group_keys(o)) + state(aggs(o)) + 8 + distinct
        return groups * per_group + hash_array(groups, 1.5)

      BUILD:
        per_row = max( validity(#join_keys) + width(join_keys(o)) + 8 + 8, 16 )
        return card_L(o) * per_row + hash_array(card_L(o), 2.0)

      SORT:
        per_row = max( validity(#sort_keys) + width(sort_keys(o)), 16 ) + 8
        return card_in(o) * per_row

      otherwise: return 0
```

## Spill — per-operator budget = M

The code does not spill "the overflow" or "all runs" as bytes. It measures how
many times the footprint exceeds the budget and charges that as extra CPU. So
`SpilledBytes` is replaced by the pass count the code actually uses, and
`SpillCpu` uses the real coefficients.

```
function Passes(o):                    # 0 means "fits, no spill"
    b = Bytes(o)
    if b <= M: return 0
    return ceil(b / M)

function Spilled(o):                    # boolean flag recorded in the spilled set
    return Passes(o) > 0

# extra CPU work-count incurred by spilling
function SpillCpu(o):
    p = Passes(o)
    if p == 0: return 0
    switch CostClass(o, SINK):
      GROUP:  return card_in(o)            * (2 * w * p)     # repartition + rehash, per pass
      BUILD:  return (card_L(o)+card_R(o)) * (2 * w * p)     # re-scan build + probe, per pass
      SORT:   return card_in(o) * 2 * ceil(log2(p)) * w      # external merge levels
```

## Plan estimate

```
function PlanEstimate(plan):
    N = 0
    spilled = { }
    for (o, role) in all_operator_roles(plan):     # join contributes BUILD and PROBE
        N += WorkCount(o, role)
        if role == SINK:
            N += SpillCpu(o)
            if Spilled(o): spilled.add(CostClass(o, SINK))
    return N, spilled                              # single CPU-style total; no max(), no I/O term
```

## How Es and Ef come out

```
function EstimateFullTime(query, sample_time):
    Es, _       = PlanEstimate(EXPLAIN(query) on sample db)   # sample NDVs
    Ef, spilled = PlanEstimate(EXPLAIN(query) on full   db)   # full   NDVs
    return sample_time * Ef / Es, (spilled is non-empty)
```

## Deviations from the requested template (the "small changes")

Three, all in how spill is combined. `WorkCount` and `Bytes` match the code
exactly.

- **Spill is CPU, not I/O bytes.** The code has no separate `N_io` accumulator
  and never returns spilled bytes as a distinct quantity. It converts the
  footprint into a pass count `ceil(Bytes/M)` and adds CPU work. `SpilledBytes`
  is therefore replaced by `Passes`, and its byte value is used only as a
  boolean to flag the class in `spilled`.
- **Combine is a sum, not a max.** `PlanEstimate` returns `N_cpu` alone. The
  template's `max(N_cpu, w·N_io)` collapses to `N_cpu` here because `N_io` is
  always zero. The roofline max-form is a deliberate model change, not what the
  current code computes.
- **Spill coefficient.** The template charges one extra scan (coefficient 1).
  The code charges `2·w·passes` for hash operators and `2·w·ceil(log2 passes)`
  for sort, so a spill is amplified by at least `1 + 2·w = 21×`, growing with
  how far the footprint exceeds the budget.

Reading note: `Bytes(o)` floors each per-row width at the old flat constant
(16 for join and sort) and always includes the hash or pointer array, so the
refined footprint is strictly larger than the pre-refinement one — any query
flagged as spilling before is still flagged now.
