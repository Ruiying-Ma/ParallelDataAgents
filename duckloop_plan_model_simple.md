# A-priori Plan Cost Model — Simplified (Optimistic) Version

A stripped-down version of `duckloop_plan_model.md`. It **drops pipeline topology, the critical path,
and the coexistence-based memory peak**. Each operator carries just two numbers (`CpuWork`, `Bytes`);
the per-operator memory budget is the whole `M`; spill is decided per operator; and the plan estimate
is a single `max(W_cpu/p, W_io)` (with `W_io` already in seconds).

**This is an OPTIMISTIC estimate (a lower-bound-style number):**
- per-op budget `= M` (ignores that coexisting breakers share `M`) ⇒ **under-predicts spill**;
- wall `= max(W_cpu/p, W_io)` (drops the critical-path/barrier term) ⇒ **under-predicts time**;
- totals over `p` (assumes perfect thread packing, no barrier idle) ⇒ **optimistic**.

Use it as a fast, conservative-optimistic screen; use the full model for the safe (pessimistic) bound.

---

## 0. Oracles

```
# hardware / config
p          : worker threads
M          : effective memory budget = c * memory_limit   (c ~ 0.6–0.8, calibrated)
# (BW = temp-dir bandwidth = 1/c_io; NOT needed separately once c_io is used below)

# per-operator estimates (from EXPLAIN + catalog stats)
card(o)    : est. #rows OUTPUT by o
card_in(o) : #rows entering o
card_L(o), card_R(o) : join build / probe input sizes
ncols(o), width(cols), E(expr)   : #cols touched, bytes/row, per-tuple expression cost

# calibrated constants
per-tuple : c_scan c_mem c_hash c_lookup c_copy c_gather c_update c_finalize c_cmp c_move c_part c_merge
per-byte  : c_io   # time to spill one byte (write+read round trip) = 1/BW  (calibrated directly)
```

---

## 1. Per-operator: CpuWork and Bytes

```
# ---- CPU work of one operator (given its role) ----
function CpuWork(o, role):
    switch CostClass(o, role):
      SCAN        : return card_raw(o)*ncols(o)*c_scan + card_raw(o)*E(filters(o))
      MEMSCAN     : return card(o)*ncols(o)*c_mem
      STREAM      : return card_in(o)*TupleCost(o)                                   # filter/project/unnest
      PROBE       : return card_R(o)*(c_hash+c_lookup) + card(o)*c_gather            # hash-join probe
      BUILD       : return card_L(o)*(c_hash+c_copy)                                 # hash-join build
      GROUP       : return card_in(o)*(c_hash+SumUpdate(o)) + card(o)*c_finalize     # aggregate
                    # UNGROUPED_AGGREGATE has NO grouping keys -> no hash table: drop c_hash (card(o)=1),
                    # so its cost is card_in*SumUpdate + c_finalize. PERFECT_HASH_GROUP_BY uses a direct-
                    # index array (c_hash -> array index) and never spills (chosen only for a bounded domain).
      SORT        : return card_in(o)*log2(card_in(o))*c_cmp*E(keys(o)) + card_in(o)*c_move
                    # WINDOW also maps here (materialize into a ColumnDataCollection + SortStrategy sort),
                    # but this term counts ONLY the sort; the WindowExecutor frame/running-aggregate eval
                    # is extra per-row CPU NOT modeled here -> under-counts framed/running windows.
      TOPN        : return card_in(o)*log2(N(o))*c_cmp
      PRODUCT     : return card_L(o)*card_R(o)*E(cond(o))                            # nested-loop / cross / blockwise-NL
                    # EXCEPT POSITIONAL_JOIN: a positional zip, NOT a product -> linear work:
                    #   return max(card_L(o), card_R(o)) * ncols(o) * c_copy   (RHS scanned once, in lockstep)
      MERGE       : return SortCost(L)+SortCost(R)+(card_L(o)+card_R(o)+card(o))*c_merge
                    # linear merge term fits PIECEWISE_MERGE_JOIN (1 inequality) and ASOF_JOIN (sorted probe).
                    # IE_JOIN (2 inequalities) is WORSE than linear: its join phase does n*log n binary
                    # searches over sorted L1 + a WORD-PARALLEL bitmap scan ~ card_L*card_R/64, so for
                    # IE_JOIN add  card_L(o)*card_R(o)*c_ie   ( c_ie ~ c_merge/64 ; >= card(o)*c_merge ).
                    # NB: calibrate.py fits c_merge FROM an IE join with the linear model, so the measured
                    # c_merge is size-dependent (absorbs n/64 at the calibration size) -- treat as c_ie*64.
      MATERIALIZE : return card_in(o)*ncols(o)*c_copy
      FREE        : return 0   # LIMIT / STREAMING_LIMIT (but LIMIT_PERCENT is MATERIALIZE, not FREE)

# ---- Spillable footprint of one operator (breakers only; 0 otherwise) ----
function Bytes(o):
    switch CostClass(o, SINK):
      GROUP       : return card(o)*(width(keys(o)+aggstate(o)) + 8) + NextPow2(card(o)*1.5)*8
      BUILD       : return card_L(o)*(width(buildcols(o)) + 16) + PtrTable(card_L(o))*8
      SORT        : return card_in(o)*width(keys(o)+payload(o))
      MERGE       : return card_L(o)*width(lhscols(o)) + card_R(o)*width(rhscols(o))
                    # merge/inequality join materializes+sorts its input(s): IE_JOIN and ASOF_JOIN sort
                    # BOTH sides; a PIECEWISE_MERGE_JOIN (one inequality) sorts only the RHS -> drop card_L
      PRODUCT     : return card_R(o)*width(rhscols(o))
                    # nested-loop / cross / blockwise-NL materialize the INNER (right) side into a
                    # (spillable) ColumnDataCollection; the left side streams and re-scans it.
                    # POSITIONAL_JOIN also lands here for Bytes (it materializes the RHS the same way),
                    # BUT its CpuWork is linear, not card_L*card_R -- see CpuWork PRODUCT note.
      MATERIALIZE : return card(o)*width(outcols(o))
                    # CTE / RECURSIVE_CTE / RECURSIVE_KEY_CTE / RESULT_COLLECTOR, and LIMIT_PERCENT
                    # (it buffers ALL input into a ColumnDataCollection to compute the % -> breaker)
      else        : return 0
```

### `CostClass(o, role)` — physical operator → class mapping

Every query-relevant `PhysicalOperatorType` (DuckDB `physical_operator_type.hpp`), source-verified.
"breaker?" = has a blocking `GlobalSinkState` that materializes state (⇒ a `Bytes(o)`/`SpillCost(o)` case).

```
class        physical operators                                                        breaker?
-----------  ------------------------------------------------------------------------  --------
SCAN         TABLE_SCAN                                                                 no
MEMSCAN      COLUMN_DATA_SCAN, CHUNK_SCAN, CTE_SCAN, DELIM_SCAN, EXPRESSION_SCAN,       no
             RECURSIVE_CTE_SCAN, RECURSIVE_RECURRING_CTE_SCAN, POSITIONAL_SCAN,
             DUMMY_SCAN(->FREE)
STREAM       FILTER, PROJECTION, UNNEST, STREAMING_WINDOW, STREAMING_SAMPLE, UNION      no
PROBE        HASH_JOIN (probe/OP role);  LEFT_DELIM_JOIN, RIGHT_DELIM_JOIN              (join no;
             (delim joins ALSO run a distinct hash-agg = a hidden breaker, not costed)  distinct yes)
BUILD        HASH_JOIN (SINK role)                                                      YES (hash table)
GROUP        HASH_GROUP_BY, PARTITIONED_AGGREGATE (+c_part),                            YES (radix HT)
             PERFECT_HASH_GROUP_BY (c_hash->direct index; bounded domain, no spill),    (perfect: no)
             UNGROUPED_AGGREGATE (card=1, NO hash: drop c_hash),                        (ungrouped: no)
             RESERVOIR_SAMPLE (bounded reservoir), PIVOT                                (reservoir: no)
SORT         ORDER_BY;  WINDOW (SORT covers materialize+sort; window-fn eval extra)     YES (sorted runs)
TOPN         TOP_N (bounded heap ~N rows; Bytes->0 fine unless N huge)                  YES (small heap)
PRODUCT      NESTED_LOOP_JOIN, BLOCKWISE_NL_JOIN, CROSS_PRODUCT (materialize inner RHS) YES (RHS CDC)
             POSITIONAL_JOIN: Bytes like PRODUCT, but LINEAR CpuWork = max(cL,cR)*copy  YES (RHS CDC)
             and a SINGLE RHS rescan on spill (a positional zip, NOT a product)
MERGE        PIECEWISE_MERGE_JOIN (sorts RHS only), IE_JOIN (sorts both; +bitmap term), YES (sorted table)
             ASOF_JOIN (sorts both by partition+time)
MATERIALIZE  CTE, RECURSIVE_CTE (x iterations), RECURSIVE_KEY_CTE, RESULT_COLLECTOR,    YES (CDC)
             LIMIT_PERCENT (buffers ALL input to compute the %)
FREE         LIMIT, STREAMING_LIMIT, LIMIT_PERCENT? -> NO (see MATERIALIZE),            no
             SET, SET_VARIABLE, PRAGMA, TRANSACTION, EXPLAIN, EXPLAIN_ANALYZE,
             EMPTY_RESULT, PREPARE/EXECUTE, VACUUM, LOAD, ATTACH/DETACH, all DDL
```

Not modeled (write/DDL/util — outside read-query cost): INSERT, BATCH_INSERT, DELETE_OPERATOR,
UPDATE, MERGE_INTO, CREATE_TABLE_AS (a MATERIALIZE-like sink writing `card` rows), COPY_TO_FILE /
BATCH_COPY_TO_FILE (file sinks), COPY_DATABASE, EXPORT, INOUT_FUNCTION, CREATE_SECRET, PIVOT-helpers.

Non-obvious cases (all source-verified): **ASOF_JOIN→MERGE** (sort breaker, both sides — NOT a
streaming probe); **POSITIONAL_JOIN→PRODUCT for Bytes only** (linear CpuWork + single RHS rescan);
**LIMIT_PERCENT→MATERIALIZE** (buffers all input — NOT FREE like plain LIMIT); **RECURSIVE_KEY_CTE→
MATERIALIZE**; **UNGROUPED_AGGREGATE** drops `c_hash`; **PERFECT_HASH_GROUP_BY** never spills.

---

## 2. Spill — per-operator budget = M (the simplification)

```
# Each breaker is given the WHOLE budget M (no coexistence sharing).  <-- optimistic
function Spilled(o):  return max( 0, Bytes(o) - M )

# SpillCost(o) -> (extra_cpu, io_bytes) ; 0 unless a breaker overflows M
function SpillCost(o):
    s = Spilled(o)
    if s == 0: return (0, 0)
    switch CostClass(o, SINK):
      GROUP : return ( card_in(o)*c_part ,  s )
      BUILD : return ( (card_L(o)+card_R(o))*c_part ,  s + probe_bytes(o) )
      SORT  : return ( 0 ,  Bytes(o) )          # external sort spills ALL runs, not just the overflow
      MERGE : return ( 0 ,  Bytes(o) )          # merge/IE join spills its sorted input(s) (see Bytes(o))
      PRODUCT     : return ( 0 ,  n_outer_blocks(o)*Bytes(o) )   # inner (RHS) re-read once per outer block
                    # POSITIONAL_JOIN: RHS scanned ONCE in lockstep -> use ( 0, Bytes(o) ), not n_outer_blocks*
      MATERIALIZE : return ( 0 ,  s )
      else  : return ( 0, 0 )
      # TOP_N is a blocking heap sink bounded by N; footprint ~ N*width(payload) (Bytes->0 here is fine
      # while N is small; only a very large LIMIT makes it spill).  LEFT/RIGHT_DELIM_JOIN additionally
      # run a distinct hash-aggregate sink (a breaker) whose build footprint this PROBE mapping ignores.
```

---

## 3. Totals and the plan estimate

```
# sum over ALL operator-roles (a hash join contributes BUILD work AND PROBE work)
function PlanEstimate(plan):
    W_cpu = 0 ; W_io = 0
    for (o, role) in all_operator_roles(plan):
        cpu           = CpuWork(o, role)
        (xcpu, io)    = (role == SINK) ? SpillCost(o) : (0, 0)
        W_cpu += cpu + xcpu
        W_io  += io * c_io               # bytes × per-byte time -> SECONDS (c_io = 1/BW)
    return max( W_cpu / p ,  W_io )      # W_io already in seconds -- do NOT divide by BW again
```

No pipelines, no `Deps`, no topological order, no `MemPeak` — just two sums and one `max`.

---

## 4. Why this is optimistic (and when it's fine)

| simplification | full model | effect on estimate |
|---|---|---|
| `Budget(o) = M` | `Budget(o) = M·Bytes(o)/ResidentSet(o)` (coexisting breakers share `M`) | **under-predicts spill** (an op only spills if it alone > M) |
| wall `= max(W_cpu/p, W_io)` | `max(W_cpu/p, W_io, CriticalPath)` | **under-predicts time** (ignores barrier serialization) |
| totals over `p` | pipeline-aware scheduling | assumes perfect packing → **optimistic** |

Each term (`W_cpu/p`, `W_io`) is a genuine lower bound on wall; dropping `CriticalPath` and using
`Budget=M` only make it more optimistic. So `PlanEstimate` ≈ a **lower bound** (modulo cardinality error).

Good enough when: one heavy pipeline dominates (little barrier idle), and breakers don't heavily coexist
(so per-op `Budget=M` ≈ the real shared budget). Otherwise fall back to the full model for the safe bound.

---

## 5. TL;DR

```
per operator : CpuWork(o,role), Bytes(o)
spill        : Spilled(o) = max(0, Bytes(o) - M) ;  SpillCost(o) -> (extra_cpu, io)
totals       : W_cpu = Σ (CpuWork + extra_cpu) ;  W_io = Σ io_bytes * c_io   (seconds)
estimate     : Cost ≈ max( W_cpu / p ,  W_io )          # optimistic (no pipelines, no critical path)
```
Infinite memory ⇒ `W_io = 0` ⇒ `Cost ≈ W_cpu / p`.

---

## Calibrated constants across the 6 workers (cold cache, p=1)

Measured with `test_cost_estimate/calibrate/calibrate.py` (cold cache, `threads=1`) on all six
`e2-highmem-4` workers. Per-worker JSONs: `test_cost_estimate/calibrate/results_v2/calib_parallel-worker-*.json`.
(`e2` is a shared-core/burstable family that does not pin a physical CPU, so per-run absolute values
drift with the underlying host; w6 is the fast outlier this run.)  `c_merge` is now the LINEAR merge/emit
constant (proxied by `c_cmp + c_move`); `c_ie` is the NEW per-candidate-PAIR IE_JOIN bitmap constant
(model term `card_L·card_R·c_ie`, `c_ie ≈ c_merge/64`).  `c_ie` is per-pair and `c_io` is per-byte —
different units from the per-tuple constants, so they are shown for reference and not used as the ratio base.

### 1. Per-worker absolute values (ns per unit; `c_ie` = ns/pair, `c_io` = ns/byte)
| constant | w1 | w2 | w3 | w4 | w5 | w6 |
|---|---|---|---|---|---|---|
| c_scan | 1.831 | 1.636 | 1.431 | 1.325 | 1.380 | 1.174 |
| c_mem | 0.245 | 0.304 | 0.290 | 0.269 | 0.319 | 0.218 |
| c_copy | 35.764 | 33.197 | 34.663 | 30.905 | 32.188 | 20.456 |
| c_hash | 13.896 | 11.257 | 13.488 | 12.291 | 12.041 | 7.996 |
| c_lookup | 28.742 | 38.969 | 41.763 | 34.509 | 35.149 | 14.713 |
| c_gather | 35.764 | 33.197 | 34.663 | 30.905 | 32.188 | 20.456 |
| c_update | 0.890 | 0.759 | 0.683 | 0.683 | 0.674 | 0.525 |
| c_finalize | 35.764 | 33.197 | 34.663 | 30.905 | 32.188 | 20.456 |
| c_cmp | 1.292 | 1.318 | 1.272 | 1.188 | 1.158 | 0.780 |
| c_move | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 | 0.000 |
| c_part | 35.647 | 27.890 | 21.882 | 12.291 | 12.041 | 16.162 |
| c_merge | 1.292 | 1.318 | 1.272 | 1.188 | 1.158 | 0.780 |
| c_ie (ns/pair) | 0.009 | 0.008 | 0.012 | 0.008 | 0.007 | 0.006 |
| c_io_per_byte (ns/byte) | 10.150 | 10.572 | 10.536 | 10.903 | 7.806 | 9.574 |

### 2. Mean and CV% across workers (all 6)
| constant | mean (ns) | CV% | n |
|---|---|---|---|
| c_scan | 1.463 | 14.6 | 6 |
| c_mem | 0.274 | 12.6 | 6 |
| c_copy | 31.196 | 16.2 | 6 |
| c_hash | 11.828 | 16.3 | 6 |
| c_lookup | 32.307 | 27.4 | 6 |
| c_gather | 31.196 | 16.2 | 6 |
| c_update | 0.703 | 15.5 | 6 |
| c_finalize | 31.196 | 16.2 | 6 |
| c_cmp | 1.168 | 15.6 | 6 |
| c_move | 0.000 | 0.0 | 6 |
| c_part | 20.986 | 40.9 | 6 |
| c_merge | 1.168 | 15.6 | 6 |
| c_ie (per pair) | 0.008 | 19.8 | 6 |
| c_io_per_byte /byte | 9.923 | 10.4 | 6 |

### 3. Constant in `c_mem` units (`c_mem` = 1)
Units = mean(constant) / mean(`c_mem`), all 6 workers (`mean(c_mem)` = 0.274 ns).
| constant | units (c_mem = 1) |
|---|---|
| c_scan | 5.33 |
| c_mem | 1.00 |
| c_copy | 113.76 |
| c_hash | 43.13 |
| c_lookup | 117.81 |
| c_gather | 113.76 |
| c_update | 2.56 |
| c_finalize | 113.76 |
| c_cmp | 4.26 |
| c_move | 0.00 |
| c_part | 76.53 |
| c_merge | 4.26 |
| c_ie (per pair) | 0.03  (× pair; different unit) |
| c_io (per byte) | 36.19  (× byte; ≈ 1158 per 32 B tuple) |

Notes: `c_move ≈ 0` (sort attributed to `c_cmp·n·log n`), so `c_merge = c_cmp = 4.26` units;
`c_gather`/`c_finalize`/`c_part` are proxies; `c_ie` ≈ 0.03 units *per candidate pair* (word-parallel,
`≈ c_merge/64`), and `c_io` ≈ 36 units *per byte* — one spilled 32 B tuple ≈ 1158 `c_mem`-units, i.e.
spilling dominates once it happens.
