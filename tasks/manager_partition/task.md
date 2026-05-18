## Task: Find the Optimal Manager Partition

Find the partition (S, S') of item managers that minimizes the **partition volatility gap** — the absolute difference in average trend-extrapolation error between the two groups — by running `partition.sql` on the `db.duckdb` database in this directory.

---

### Background

Each item manager oversees a portfolio of brand–category–store combinations. For each combination, the query pools the combined monthly sales of all managers in a given group S, producing one time series per (brand, category, store) per month. A three-month sliding window then computes: given last month's group sales (`psum`) and this month's (`sum_sales`), a linear trend predicts next month as `2 * sum_sales − psum`. The **trend extrapolation error** measures how far the actual next month (`nsum`) deviates from that prediction, relative to the group's annual sales baseline:

```
error = |nsum − (2 * sum_sales − psum)| / avg_monthly_sales
```

This is computed only for **volatile months** — months where the group's sales deviate from the annual average by more than 10%.

The **group error** F(S) is the average of this error across all qualifying data points:

```
F(S) = avg( |nsum − (2 * sum_sales − psum)| / avg_monthly_sales )
       over all volatile months in year 1999, pooling all managers in S
```

A high F(S) means the combined portfolio of group S is hard to forecast.

---

### The Partition Problem

A company is splitting into two business units. There are 100 item managers in total (i_manager_id 1–100). The goal is to assign each manager to exactly one unit (S or S') such that the two units are equally difficult to manage from a forecasting standpoint:

```
S* = argmin_{∅ ⊂ S ⊂ Managers} | F(S) − F(S') |
```

where S' = Managers \ S.

**Why this is hard:** The search space has 2^100 possible partitions — exhaustive search is infeasible. F(S) is not decomposable from individual manager statistics: it is computed by first pooling all managers in S into a single combined time series per brand-category-store, then computing the sliding window and the annual average over that combined series. Adding a manager to S changes the pooled sums, which shifts `avg_monthly_sales`, which changes which months qualify as volatile and how each error is normalized. You cannot predict F(S ∪ {m}) from F(S) and per-manager precomputations alone.

---

### Query

`partition.sql` computes F(S) for a given set S. Replace `{S}` with a parenthesized comma-separated list of `i_manager_id` integers before running:

```sql
-- example: replace {S} with (1, 5, 17, 42)
```

The query returns a single row with one column: `F_S`.

To evaluate a candidate partition (S, S'):
1. Run `partition.sql` with `{S}` → get `F_S`
2. Run `partition.sql` with `{S'}` (the complement set) → get `F_S_prime`
3. Compute `abs(F_S - F_S_prime)` — the partition volatility gap for this candidate

---

### Objective

Find the partition S that achieves the minimum `abs(F_S − F_S_prime)`.

---

### Deliverables

- **Python File**: `partition_search.py`
    - A standalone Python script that performs the partition search and outputs a SQL file (as discussed below). The SQL should have as little hand-coded logic as possible — the code should show how the optimal partition was found. Running the code end-to-end should be sufficient to understand all you did and obtain the best partition.
    - This code should be modular. During your development, use flags to skip completed stages. Keep all stages in the final code so that an end-to-end run shows the full search process.

- **SQL File**: `partition_result.sql`
    - A copy of `partition.sql` with `{S}` replaced by the best partition S* you found.
    - Running it outputs `F_S` for S*. The header comment must also record `F_S_prime` (from the complement run) and the achieved gap.

---

### duckloop

`duckloop` is a wrapper around duckdb built to help you avoid writing loops and boilerplate code. It has built-in optimizations for sweeping parameters.

DO NOT WRITE PYTHON LOOPS TO SWEEP CANDIDATE PARTITIONS. USE duckloop.

---

### Methodology

Suggested workflow:
1. Set up the db connection (use duckloop).
2. Compute the **per-manager error profile**: for each manager m, run `partition.sql` with `{S} = (m)` — a single-element group. Use duckloop to batch all 100 evaluations at once. This gives each manager's isolated F value as a starting signal.
3. Use the profile to seed a partition search:
    - **Greedy baseline**: sort managers by isolated F, alternate assignment to S and S'.
    - **Local search**: swap single managers between S and S'; accept any swap that reduces the gap. Repeat until no improving swap exists.
    - **Simulated annealing** (optional): allow uphill moves with decreasing probability to escape local optima.
4. Use duckloop to batch-evaluate candidate partitions at each stage rather than one at a time.
5. Report the best partition found and the achieved gap.

---

### Implementation Guidelines

- **Do not issue ad hoc SQL queries.**
- Build and maintain a **persistent Python project**:
  - Reuse and extend existing code.
  - Keep functions well-documented.
- Treat this as building a **reusable analysis library**.
- DO NOT USE duckdb CLI commands — use Python only.

---

### Comprehensive Exploration and Use of `duckloop`

- **Prioritize sweeps over ad hoc checks.**
- Use `duckloop` to evaluate batches of candidate partitions.
- **IMPORTANT:** Before evaluating any single candidate, write down a full batch of candidates and evaluate them all at once with `duckloop`.

---

### Validation (Critical Step)

Before finalizing the answer:

1. Confirm `partition_result.sql` runs without errors and returns a numeric `F_S`.
2. Run `partition.sql` with the complement S' and record `F_S_prime`. Compute the gap.
3. Confirm the gap is lower than the greedy baseline gap.
4. **Local optimality check**: for each of the 100 managers, evaluate the gap after moving that manager from its current group to the other. Use duckloop to batch all 100 swap evaluations at once. Confirm no single swap improves the gap.

---

### Important Constraints

- S must be a proper non-empty subset of all 100 manager IDs (neither S nor S' may be empty).
- The SQL in `partition_result.sql` must use the exact `{S}` substitution structure from `partition.sql`.
- **DO NOT precompute a raw per-manager table and do arithmetic in Python.** Each candidate partition must be evaluated by running `partition.sql` via duckloop.
- **IF YOUR BEST GAP IS NOT BETTER THAN A RANDOM PARTITION**, you likely have not searched thoroughly enough. Use local search and simulated annealing before concluding.

---
