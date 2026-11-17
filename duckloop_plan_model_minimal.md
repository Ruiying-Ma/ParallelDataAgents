# A-priori Plan Cost Model — Minimal (unit-cost) Version

The most stripped-down form of the model. On top of the optimistic simplifications in
`duckloop_plan_model_simple.md` (per-op budget `M`, no pipelines, no critical path), it adds:

- **all per-tuple CPU constants are equal** ⇒ an operator's CPU work is just its **work-count**
  (rows, or `n·log n`, or `n·m` — unit-weighted);
- **CPU time unit = 1, I/O time unit = w** ⇒ the coefficients collapse to `c_*/p → 1` and `c_io/BW → w`.

So the whole plan estimate is:
```
Cost ≈ max( N_cpu ,  w · N_io )
```
where `N_cpu` = total CPU work-count, `N_io` = total spilled bytes, and `w` = cost of one spilled byte
relative to one CPU work-unit. (Units: the CPU coefficient `c_*/p` is normalized to 1, so `p` is folded
into the time unit and into `w`; see the note at the end for the `p`-explicit variant.)

This is an **optimistic** estimate (under-predicts spill and time); use the full model for a safe bound.

---

## 0. Oracles

```
w  : I/O-vs-CPU cost ratio  (time for one spilled byte / time for one CPU work-unit)
M  : effective memory budget = c * memory_limit
card(o), card_in(o), card_L(o), card_R(o) : cardinalities (from EXPLAIN / stats)
ncols(o), width(cols)                     : #columns touched, bytes/row (for breakers)
```

---

## 1. Per-operator: WorkCount and Bytes

```
# ---- CPU work-count of one operator (all per-tuple constants = 1) ----
function WorkCount(o, role):
    switch CostClass(o, role):
      SCAN        : return card_raw(o) * ncols(o)                 # scan rows × columns read
      MEMSCAN     : return card(o) * ncols(o)
      STREAM      : return card_in(o)                             # filter / project / unnest
      PROBE       : return card_R(o) + card(o)                    # probe rows + gathered matches
      BUILD       : return card_L(o)                              # hash-join build
      GROUP       : return card_in(o) + card(o)                   # per-row update + per-group finalize
      SORT        : return card_in(o) * log2(card_in(o))          # ORDER_BY / WINDOW
      TOPN        : return card_in(o) * log2(N(o))
      PRODUCT     : return card_L(o) * card_R(o)                  # nested-loop / cross
      MERGE       : return card_L(o)*log2(card_L(o)) + card_R(o)*log2(card_R(o)) + card(o)
      MATERIALIZE : return card_in(o) * ncols(o)                  # CTE / result collector
      FREE        : return 0

# ---- Spillable footprint of one operator (breakers only; 0 otherwise) ----
function Bytes(o):
    switch CostClass(o, SINK):
      GROUP       : return card(o)*(width(keys(o)+aggstate(o)) + 8) + NextPow2(card(o)*1.5)*8
      BUILD       : return card_L(o)*(width(buildcols(o)) + 16) + PtrTable(card_L(o))*8
      SORT        : return card_in(o)*width(keys(o)+payload(o))
      MATERIALIZE : return card(o)*width(outcols(o))
      else        : return 0
```

---

## 2. Spill — per-operator budget = M

```
function SpilledBytes(o):
    b = Bytes(o)
    if b <= M: return 0
    if CostClass(o,SINK) in {SORT, MERGE}: return b        # external sort spills ALL runs
    return b - M                                           # others spill just the overflow

# extra CPU work-count incurred by spilling (repartition scan for hash ops)
function SpillCpu(o):
    if SpilledBytes(o) == 0: return 0
    if CostClass(o,SINK) in {GROUP}:  return card_in(o)
    if CostClass(o,SINK) in {BUILD}:  return card_L(o) + card_R(o)
    return 0
```

---

## 3. Plan estimate

```
function PlanEstimate(plan):
    N_cpu = 0 ; N_io = 0
    for (o, role) in all_operator_roles(plan):          # a hash join contributes BUILD and PROBE
        N_cpu += WorkCount(o, role)
        if role == SINK:
            N_cpu += SpillCpu(o)
            N_io  += SpilledBytes(o)
    return max( N_cpu ,  w * N_io )
```

That's the whole model: two sums and one `max`.

---

## 4. Reading it

- **Infinite memory** (or nothing spills): `N_io = 0` ⇒ `Cost ≈ N_cpu` — pure total CPU work-count.
- **Spilling**: `w · N_io` competes with `N_cpu`; when spill is heavy and `w` is large (slow disk), the
  I/O term wins and `Cost ≈ w · N_io` — time is *bytes spilled × per-byte I/O cost*.
- **`w`** is the one knob capturing the CPU/IO gap: `w ≫ 1` on slow disks (spill dominates), `w → 0` when
  I/O is free relative to CPU.

Cardinality still drives everything; only the constant weights are gone.

---

## 5. Where `p` went (unit convention)

The form `Cost ≈ max(N_cpu, w·N_io)` folds threads into the unit: the CPU coefficient `c_*/p` is defined
as the time unit `1`, so `w = (c_io/BW)/(c_*/p) = c_io·p/(BW·c_*)` **grows with `p`** (more threads ⇒ CPU
cheaper per wall-second, disk `BW` fixed ⇒ spill relatively costlier).

If you prefer `p` explicit and `w` hardware-only:
```
Cost ≈ max( N_cpu / p ,  w · N_io ) ,   w = (c_io/BW)/c_*   (p-independent)
```
Both are equivalent; pick whether `p` lives inside `w` or stays as an explicit divisor.

---

## 6. TL;DR

```
per operator : WorkCount(o,role)  (rows / n·log n / n·m) ;  Bytes(o)  (breakers)
spill        : SpilledBytes(o) = overflow past M (all runs for sort) ; SpillCpu(o) = repartition scan
totals       : N_cpu = Σ (WorkCount + SpillCpu) ;  N_io = Σ SpilledBytes
estimate     : Cost ≈ max( N_cpu ,  w · N_io )      # cpu unit = 1, io unit = w ; optimistic
```
