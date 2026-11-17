# A-priori Memory & Time Cost Model for DuckDB-style Vectorized Plans

A single, self-contained model that predicts, **before execution**, for a physical plan:

- **memory** — peak resident spillable bytes (does it fit? does it spill?),
- **cost** — total CPU work and total spill I/O,
- **wall** — end-to-end time, accounting for threads, spill bandwidth, and pipeline barriers.

It is driven by **cardinalities** (from the optimizer / `EXPLAIN`) plus a small set of **calibrated
constants**. Everything DuckDB-specific is wrapped as a named oracle, so the pseudocode is readable
without the engine source. Design facts it encodes (all from DuckDB v1.5.2):

- A plan is a **DAG of pipelines**; a pipeline is a **linear** `source → ops… → sink`.
- Each operator has a role: **SOURCE / OP (streaming) / SINK (breaker, materializes)**. A hash join is a
  SINK on its build side and a streaming OP on its probe side.
- **Spill is a buffer-manager mechanism**: when the resident spillable footprint exceeds the memory
  budget, breaker data is written to a temp dir and read back — that I/O is the only thing finite memory
  adds to the cost.
- Parallelism: **intra-pipeline** (morsels over `p` threads); **independent pipelines overlap** (share
  the pool); **dependent pipelines serialize** at the breaker barrier.

---

## 0. Notation and oracles

```
# ---- hardware / configuration ----
p          : worker threads                          (PRAGMA threads)
BW         : temp-dir I/O bandwidth (bytes/sec)
mem_limit  : memory budget (bytes)                   (PRAGMA memory_limit)
c          : spill-threshold fraction (calibrated, ~0.6–0.8);   M := c * mem_limit

# ---- per-operator estimates (a priori: EXPLAIN + catalog stats) ----
card(o)              : est. #rows OUTPUT by operator o
card_in(o)           : #rows entering o (its streamed input)
card_L(o), card_R(o) : the two input sizes of a join   (L = build/inner, R = probe/outer)
ncols(o)             : #columns o touches
width(cols)          : bytes per row for a set of columns   (Σ physical type widths + validity)
E(expr)              : per-tuple cost of an expression  (colref/const≈0; +,cmp,AND≈1; cast/LIKE/regex≫1)

# ---- calibrated constants ----
per-tuple : c_scan c_mem c_hash c_lookup c_copy c_gather c_update c_finalize c_cmp c_move c_part c_merge
per-byte  : c_wr c_rd            # temp write / read  (~ 1/BW)

# ---- structure oracles ----
Pipelines(plan)  : the pipeline DAG; each pipeline P = (source, [op…], sink), each element with a role
Deps(P)          : pipelines P depends on (P reads breakers they built)
children(o)      : input operators of o in the operator tree
role in {SOURCE, OP, SINK} ;  is_breaker(o) := o can act as a SINK (materializes its input)
CostClass(o,role): maps (operator type, role) to one of the classes used below (table at the end)
```

---

## 1. Per-operator primitives

Two per-operator quantities: its **CPU work** (assuming it stays in memory) and its **footprint**
(spillable bytes, breakers only).

```
# ---------- 1a. CPU work of one operator, given its role in a pipeline ----------
function CpuWork(o, role):
    switch CostClass(o, role):
      SCAN        : return card_raw(o)*ncols(o)*c_scan + card_raw(o)*E(filters(o))   # base-table scan (+pushdown)
      MEMSCAN     : return card(o)*ncols(o)*c_mem                                     # scan a materialized collection
      STREAM      : return card_in(o)*TupleCost(o)                                    # filter / project / unnest
      PROBE       : return card_R(o)*(c_hash+c_lookup) + card(o)*c_gather             # hash-join probe (OP role)
      BUILD       : return card_L(o)*(c_hash+c_copy)                                  # hash-join build (SINK role)
      GROUP       : return card_in(o)*(c_hash+SumUpdate(o)) + card(o)*c_finalize      # aggregate (SINK)
      SORT        : return card_in(o)*log2(card_in(o))*c_cmp*E(keys(o)) + card_in(o)*c_move  # ORDER_BY/WINDOW (SINK)
      TOPN        : return card_in(o)*log2(N(o))*c_cmp                                # bounded heap (SINK)
      PRODUCT     : return card_L(o)*card_R(o)*E(cond(o))                             # nested-loop / cross
      MERGE       : return SortCost(L)+SortCost(R)+(card_L(o)+card_R(o)+card(o))*c_merge  # merge / asof
                    # linear merge term fits PIECEWISE_MERGE_JOIN (1 ineq) and ASOF_JOIN (sorted probe).
                    # IE_JOIN (2 ineq) join phase is super-linear: n*log n binary searches + a word-parallel
                    # bitmap scan ~ card_L*card_R/64 -> for IE_JOIN add card_L(o)*card_R(o)*c_ie
                    # ( c_ie ~ c_merge/64, bounded below by card(o)*c_merge ). c_merge as calibrated from an
                    # IE join is really c_ie*64 fit at one size -> size-dependent if used as a linear term.
      MATERIALIZE : return card_in(o)*ncols(o)*c_copy                                 # CTE / result collector (SINK)
      FREE        : return 0                                                          # LIMIT / SET / DDL …
    # TupleCost(o): sum of per-tuple constants + E(expr) for a streaming op.
    # SumUpdate(o): Σ per-aggregate state-update cost (count≈1, sum≈1, avg≈2, stddev≈3, …).

# ---------- 1b. Spillable footprint of one operator (memory), breakers only ----------
function Bytes(o):                          # resident spillable bytes; 0 if o is not a breaker
    switch CostClass(o, SINK):
      GROUP       : return card(o)*(width(keys(o)+aggstate(o)) + 8) + NextPow2(card(o)*1.5)*8   # rows + hash-table
      BUILD       : return card_L(o)*(width(buildcols(o)) + 16) + PtrTable(card_L(o))*8          # rows(+hash,ptr) + ptr array
      SORT        : return card_in(o)*width(keys(o)+payload(o))                                  # all rows materialized
      MATERIALIZE : return card(o)*width(outcols(o))                                             # columnar
      else        : return 0
    # +8/+16 = stored hash / (hash+next-ptr); NextPow2(n*1.5)/PtrTable(n) = hash-table capacities.
```

---

## 2. Memory model — peak resident footprint (topology-optimized)

The peak spillable memory is **not** the sum of all breakers: it is the maximum, over execution time, of
the footprints of breakers **resident simultaneously**. A breaker is resident from when its build finishes
until its consumer finishes; so a breaker coexists with the direct inputs it consumes, and independent
builds can be concurrent (threads>1). A single post-order pass over the operator tree computes it — a safe
over-estimate that is tighter than the plain sum.

```
# MemPeak(o) -> (peak, carry)
#   peak  = max resident spillable bytes at any moment within o's subtree
#   carry = spillable bytes that stay resident while o's PARENT consumes o's output
function MemPeak(o):
    ch      = [ MemPeak(c) for c in children(o) ]
    peaks   = [ p for (p,_) in ch ]
    carries = [ q for (_,q) in ch ]

    # moment when children are being BUILT (independent builds may overlap under threads>1)
    if p > 1:  build_phase = sum(peaks)
    else:      build_phase = max over i of ( peaks[i] + sum(carries except i) )   # threads=1: tighter

    # moment when o itself executes: o resident + the inputs it is consuming
    resident_here = Bytes(o) + sum(carries)

    peak  = max( build_phase, resident_here, 0 )
    carry = is_breaker(o)              ? Bytes(o)      # only o persists; its descendants are freed
          : single_streaming_child(o) ? carries[0]    # filter/project pass-through
          :                             0             # scan / leaf
    return (peak, carry)

function PeakFootprint(plan):  return MemPeak(root).peak
function ResidentSet(o):       return Bytes(o) + sum( carry(c) for c in children(o) )   # breakers coexisting with o
```

Rule of thumb: **dependency-chained breakers ⇒ only consecutive ones coexist (max over windows); independent
breakers ⇒ they coexist (sum).** `PeakFootprint` collapses to `Σ Bytes` only when every breaker can be alive
at once.

---

## 3. Spill model — budget, spilled bytes, spill cost

Finite memory changes **only breakers**, and only by adding I/O (moving spilled bytes to/from disk) plus a
little repartition/merge CPU. The shared capacity `M = c·mem_limit` is split among the breakers that are
resident together; a breaker spills whatever exceeds its share.

```
function Budget(o):                         # o's share of the shared capacity M
    if not is_breaker(o) or ResidentSet(o) == 0: return +INF
    return M * Bytes(o) / ResidentSet(o)    # proportional split among coexisting breakers

function Spilled(o):  return max( 0, Bytes(o) - Budget(o) )              # bytes forced to disk
function Passes(o):   return Spilled(o)==0 ? 0 : ceil(log_fanout( Bytes(o)/Budget(o) ))  # usually 1

# SpillCost(o) -> (extra_cpu, io_bytes)     # 0 unless o is a breaker that overflows
function SpillCost(o):
    if Spilled(o) == 0: return (0, 0)
    switch CostClass(o, SINK):
      GROUP       : return ( card_in(o)*c_part*Passes(o) ,  Spilled(o)*Passes(o) )
      BUILD       : return ( (card_L(o)+card_R(o))*c_part*Passes(o) ,  Spilled(o) + probe_bytes(o) )   # build overflow + probe spill
      SORT        : return ( 0 ,  Bytes(o)*Passes(o) )                 # external sort spills ALL runs, ×merge passes
      MERGE       : return ( 0 ,  (Bytes(L)+Bytes(R))*Passes(o) )      # both sides sorted+spilled
      PRODUCT     : return ( 0 ,  n_outer_blocks(o)*inner_bytes(o) )   # spilled inner re-read per outer block
      MATERIALIZE : return ( 0 ,  Spilled(o) + Spilled(o)*(n_scans(o)-1) )   # written once, re-read per scan
      else        : return ( 0, 0 )
```

`Spilled(o) > 0 ⇔ will_spill(o)`. Equivalently, the query is spill-free iff `PeakFootprint(plan) ≤ M`.

---

## 4. Cost & wall of operator, pipeline, and plan

CPU is thread-bound (`/p`); spill I/O is bandwidth-bound (`/BW`); the two overlap, so **wall = max**, not sum.

```
# ---------- operator: (cpu, io) ----------
function OperatorCost(o, role):
    cpu        = CpuWork(o, role)
    (xcpu, io) = (role == SINK) ? SpillCost(o) : (0, 0)
    return ( cpu + xcpu , io )

# ---------- pipeline ----------
function PipelineWork(P):
    cpu = sum OperatorCost(o,role).cpu  for (o,role) in P
    io  = sum OperatorCost(o,role).io   for (o,role) in P
    return (cpu, io)

function PipelineWall(P):
    (cpu, io) = PipelineWork(P)
    return max( cpu/p , io/BW )                 # compute and spill I/O overlap within a pipeline

# ---------- plan ----------
function PlanCost(plan):                        # total resource usage
    W_cpu = sum PipelineWork(P).cpu  for P in Pipelines(plan)
    W_io  = sum PipelineWork(P).io   for P in Pipelines(plan)
    return (W_cpu, W_io)

function PlanWall(plan):
    (W_cpu, W_io) = PlanCost(plan)
    return max( W_cpu/p ,  W_io/BW ,  CriticalPath(plan) )     # throughput(cpu) | throughput(io) | latency

function CriticalPath(plan):                    # longest chain of DEPENDENT pipelines (barriers)
    for P in TopologicalOrder(Pipelines(plan)):
        finish[P] = PipelineWall(P) + max( { finish[D] : D in Deps(P) } ∪ { 0 } )
    return max over P of finish[P]
```

---

## 5. How to read the model

- **Memory:** `PeakFootprint(plan)` vs `M = c·mem_limit`. `≤ M` ⇒ no spill; `> M` ⇒ the excess spills.
- **Cost is piecewise in `mem_limit`:** flat (pure CPU) while every breaker fits, then it gains the spill
  I/O term once any `Bytes(o) > Budget(o)`. This is exactly the spill threshold.
- **Wall:** `max( W_cpu/p , W_io/BW , CriticalPath )`.
  - No spill, one heavy pipeline (common case): `PlanWall ≈ W_cpu/p`.
  - Heavy spill (disk ≪ RAM bandwidth): `W_io/BW` dominates — time is *bytes spilled ÷ disk bandwidth*.
  - Deep chain of dependent heavy breakers: `CriticalPath` dominates.
- **Parallelism:** dependent pipelines ADD (serialize at barriers → `CriticalPath`); independent pipelines
  OVERLAP (share the pool → captured by `W/p`). The `max` reconciles the two.
- **Cardinality is the backbone** (matching DuckDB's own join cost `C_out = Σ intermediate output cards`);
  the calibrated constants only refine relative magnitudes.

---

## 6. `CostClass(o, role)` mapping

```
SCAN        : TABLE_SCAN
MEMSCAN     : COLUMN_DATA_SCAN, CHUNK_SCAN, CTE_SCAN, DELIM_SCAN, EXPRESSION_SCAN,
              RECURSIVE_*_CTE_SCAN, POSITIONAL_SCAN
STREAM      : FILTER, PROJECTION, UNNEST, STREAMING_WINDOW, STREAMING_SAMPLE, UNION(all)
PROBE       : HASH_JOIN (probe/OP role), LEFT/RIGHT_DELIM_JOIN (+delim distinct hash-agg, a hidden breaker)
BUILD       : HASH_JOIN (SINK role)
GROUP       : HASH_GROUP_BY, PERFECT_HASH_GROUP_BY (c_index for c_hash), PARTITIONED_AGGREGATE (+c_part),
              UNGROUPED_AGGREGATE (card=1), RESERVOIR_SAMPLE (c_reservoir), PIVOT
SORT        : ORDER_BY, WINDOW
TOPN        : TOP_N
PRODUCT     : NESTED_LOOP_JOIN, BLOCKWISE_NL_JOIN, CROSS_PRODUCT
              POSITIONAL_JOIN: Bytes like PRODUCT (materializes RHS) but LINEAR CpuWork = max(card_L,card_R)*copy
                               and a SINGLE RHS rescan on spill (a positional zip, not a product)
MERGE       : PIECEWISE_MERGE_JOIN, IE_JOIN, ASOF_JOIN (sort breaker; sorts BOTH sides by partition+time)
MATERIALIZE : CTE, RECURSIVE_CTE (× iterations), RECURSIVE_KEY_CTE, RESULT_COLLECTOR,
              LIMIT_PERCENT (buffers ALL input into a ColumnDataCollection to compute the %)
FREE        : LIMIT, STREAMING_LIMIT, DUMMY_SCAN, SET, PRAGMA, TRANSACTION, EXPLAIN, DDL …
```

---

## 7. Error sources (be honest)

1. **Cardinalities** (`card`, NDV) — dominate everything; exact for base scans, shaky for correlated
   predicates and deep joins.
2. **Constants `c_*`, `c`** — hardware/type dependent; calibrate once, trust for *relative* comparisons.
3. **Effective threads `p`** — sub-linear near barriers, on skew, or when an intermediate is too small to
   fill `p`; treat as ≤ threads.
4. **`BW`** — temp-dir bandwidth varies (SSD vs NVMe vs network); one calibrated number is a first-order model.
5. **Budget split** — `Budget(o)` uses a proportional share of `M` over the coexisting set; the real
   reservation is dynamic, so treat the spill point as a band, not a knife-edge.

---

## 8. TL;DR

```
per operator : CpuWork(o,role)                          # rows·c  (+ n log n sort/window/merge; Nl·Nr NL/cross)
               Bytes(o)                                 # footprint of a breaker (rows·width + hash table)
memory       : PeakFootprint = MemPeak(root).peak       # topology DP: coexisting breakers sum, disjoint max
spill        : M = c·mem_limit ; Spilled(o)=max(0,Bytes(o)-Budget(o)) ; SpillCost(o)=(extra_cpu, io_bytes)
per operator': OperatorCost(o,role) = ( CpuWork + extra_cpu , io_bytes )
per pipeline : (cpu, io) summed ;  wall = max(cpu/p, io/BW)
per plan     : (W_cpu, W_io) summed
               wall = max( W_cpu/p , W_io/BW , CriticalPath )
```
Infinite memory ⇒ `io = 0` and it reduces to `PlanWall ≈ max(W_cpu/p, CriticalPath) ≈ W_cpu/p`.
```
