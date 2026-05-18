# TPC-DS Sweeping Tasks Brainstorm

Tasks on TPC-DS that require exhaustive search with no algorithmic shortcut. Each task fixes a query structure and sweeps over a space of inputs where every candidate requires non-trivial, non-precomputable computation.

---

## Sweep over Query Parameters

Sweep over the parameter values supplied to a parameterized query. The query structure is fixed; each candidate parameter assignment produces a distinct, non-reusable intermediate result.

### Task: Most Complementary Product Pair

**Inspiration:** "Which two products do customers buy closest together in time — the right pair to bundle in a promotion?"

**Problem:** Find the unordered pair of items `{X*, Y*}` (distinct `i_item_sk` values) that maximizes temporal-gap similarity across all customers who purchased both.

**Data:** TPC-DS `store_sales`, `catalog_sales`, `web_sales`, `item` tables.

**Background:** A merchandising team wants to know which two products customers tend to buy closest together in time — items that repeatedly appear in the same shopping windows across the customer base. This is the starting point for bundle promotions, shelf adjacency decisions, and "frequently bought together" features in the recommendation pipeline.

**Query template:** `similarity.sql`, parameterized by `{X}` and `{Y}`:

```sql
WITH x_events AS (... purchases of {X} across all channels, with channel label ...),
     y_events AS (... purchases of {Y} across all channels, with channel label ...),
     cross_gaps AS (
         SELECT xe.customer_sk, xe.date_sk, xe.channel,
                ye.date_sk, ye.channel,
                ABS(xe.date_sk - ye.date_sk) AS gap_days
         FROM x_events xe JOIN y_events ye ON xe.customer_sk = ye.customer_sk
     ),
     per_x_min AS (...), per_y_min AS (...),   -- nearest-neighbour gaps per event
     per_customer_min AS (MIN gap_days per shared customer)
SELECT
    (coverage + proximity + occasion_rate + channel_consistency) / 4.0 AS similarity
-- where:
--   coverage      = n_shared / (n_X + n_Y - n_shared)          [Jaccard of buyer sets]
--   proximity     = 1 / (1 + AVG(min_gap over all events))
--   occasion_rate = fraction of shared customers with min_gap = 0  [same-day purchases]
--   channel_consistency = fraction of cross-pairs with matching channel
```

**Sweep:** Over all C(18 000, 2) ≈ 162 million unordered item pairs `{X, Y}`.

**Objective:** `{X*, Y*} = argmax_{X ≠ Y} sim(X, Y)`

**Why non-trivial:** The `cross_gaps` CTE is a cross-join of X's purchase events with Y's purchase events scoped to shared customers. This join is specific to the `(X, Y)` pair — no precomputation of per-item statistics substitutes for it. A separable metric (e.g., computing an aggregate profile per item via `GROUP BY item_sk`, then comparing profiles) would miss within-customer event matching and yield a different, incorrect answer. Every candidate pair requires materializing its own `cross_gaps`.

---
