# Sweeping Tasks Brainstorm

General query template:

```sql
SELECT {cols}, {agg}
FROM T
WHERE {rows}
GROUP BY {cols}
HAVING {rows}
ORDER BY {cols}
LIMIT k
```

Each section below fixes all other parts and sweeps one clause.

---

## SELECT {cols}

Sweep over all sets of columns in the SELECT (and GROUP BY) clause.

### Task: Functional Dependency Discovery
**Problem:** Find the smallest set of attributes X that functionally determines Y.

**Data:** Any tabular dataset with candidate key columns.

**Solution:**

```sql
SELECT X, COUNT(DISTINCT Y)
FROM T
GROUP BY X
```
A valid FD holds when all groups return `COUNT(DISTINCT Y) = 1`.

### Task: Gene Discrimination

**Problem:** Find the set of genes that best distinguishes positive from negative samples.

**Data:** Each row is a patient sample with a binary test result (P/N) and expression levels for n genes.

| sample_id | test_result | gene_1 | gene_2 | ... | gene_n |
|-----------|-------------|--------|--------|-----|--------|
| 1         | P           | 0.1    | 0.2    | ... | 0.3    |
| 2         | N           | 0.5    | 0.6    | ... | 0.9    |
| ...       | ...         | ...    | ...    | ... | ...    |


**Solution:** For each candidate column set `{gene_i, gene_j, …}`, compute the Euclidean distance between P and N group centroids:

```sql
WITH group_avg AS (
    SELECT test_result,
           AVG(gene_i) AS avg_i,
           AVG(gene_j) AS avg_j,
           ...
    FROM T
    GROUP BY test_result
)
SELECT SQRT(
    POWER(p.avg_i - n.avg_i, 2) +
    POWER(p.avg_j - n.avg_j, 2) + ...
) AS distance
FROM group_avg p
JOIN group_avg n ON p.test_result = 'P' AND n.test_result = 'N'
```

Higher `distance` → better discriminating gene set.

---

## WHERE {rows}

Sweep over row filter conditions with other parts fixed. Two modes depending on how the ground-truth answer is defined:

### Mode 1: Search by Rows

The ground-truth answer is an explicit set of rows. The task is to find a predicate that precisely captures those rows. The predicate takes DNF form: `(attr1 = v1 AND attr2 = v2 AND ...) OR (...)  OR ...`.

#### Task: Low-Value Customer Identification via Return Reason Selection

**Problem:** Find the subset S of return reasons that minimizes the average net store sales across all customers flagged by those reasons.

**Data:** TPC-DS store_sales, store_returns, reason tables.

**Background:** For a given subset S of return reasons, only store sales that have a matching return attributed to a reason in S are considered. All other transactions — no return, or return for a reason outside S — are excluded entirely. For each included sale: `act_sales = (quantity_sold − quantity_returned) × sale_price`, i.e., the net value of the quantity the customer kept after returning. A customer's `sumsales` is the sum of `act_sales` across those transactions, representing the net revenue from their returned items (for reasons in S).

**Query template:**
```sql
SELECT AVG(sumsales) FROM (
  SELECT ss_customer_sk, SUM(act_sales) AS sumsales
  FROM (
    SELECT ss_customer_sk,
           CASE WHEN sr_return_quantity IS NOT NULL
                THEN (ss_quantity - sr_return_quantity) * ss_sales_price
                ELSE ss_quantity * ss_sales_price
           END act_sales
    FROM store_sales
    LEFT OUTER JOIN store_returns ON (sr_item_sk = ss_item_sk AND sr_ticket_number = ss_ticket_number), reason
    WHERE sr_reason_sk = r_reason_sk
      AND r_reason_desc IN {S}
  ) t
  GROUP BY ss_customer_sk
  HAVING SUM(act_sales) IS NOT NULL AND ss_customer_sk IS NOT NULL
)
```

**Predicate form:** `r_reason_desc = 'r1' OR r_reason_desc = 'r2' OR ...` — a DNF over reason values, corresponding to a subset S ⊆ {35 reasons}.

**Sweep:** Over all non-empty subsets S of the 35 TPC-DS return reasons (2³⁵ − 1 candidates; tractable up to size-3 subsets: 35 + 595 + 6,545 = 7,175 evaluations).

**Objective:** `S* = argmin_{S ≠ ∅} AVG(sumsales | S)`

**Why non-trivial:** Two effects interact non-linearly. First, S determines which customers are included — a customer appears only if they had a return for a reason in S. Second, S determines how each included customer's sales are adjusted — only returns for reasons in S reduce their net sales. Adding a reason to S can simultaneously pull in new high-value customers (raising the average) while further reducing existing customers' scores (lowering the average). These opposing effects make the objective non-monotone: the optimal subset cannot be found by ranking individual reasons and taking the best one.

#### Task: Maximum Net Refund Advantage via Return Reason Selection

**Problem:** Find the subset S of return reasons that maximizes the average net refund benefit to web return customers, subject to fixed demographic and geographic constraints.

**Data:** TPC-DS web_sales, web_returns, web_page, customer_demographics, customer_address, date_dim, reason tables.

**Background:** For a given subset S of return reasons, pool all web returns for reasons in S from the year 2000. Compute `avg(wr_refunded_cash) − avg(wr_fee)` over all pooled returns — the average net cash benefit to the customer after fees.

**Query template:**
```sql
SELECT avg(wr_refunded_cash) - avg(wr_fee) AS net_refund_advantage
FROM web_sales, web_returns, date_dim, reason
WHERE ws_item_sk = wr_item_sk
  AND ws_order_number = wr_order_number
  AND wr_returned_date_sk = d_date_sk
  AND d_year = 2000
  AND r_reason_sk = wr_reason_sk
  AND r_reason_desc IN {S}
```

**Predicate form:** `r_reason_desc = 'r1' OR r_reason_desc = 'r2' OR ...` — a DNF over reason values, corresponding to a subset S ⊆ {35 reasons}.

**Sweep:** Over all non-empty subsets S of the 35 TPC-DS return reasons.

**Objective:** `S* = argmax_{S ≠ ∅} ( avg(wr_refunded_cash | S) − avg(wr_fee | S) )`

**Why non-trivial:** Each reason has a different number of qualifying returns under the demographic/geographic/price constraints, and different per-reason averages for `wr_refunded_cash` and `wr_fee`. Pooling reasons produces a volume-weighted average — a high-volume low-value reason can dilute the combined average when added to a small high-value reason. The optimal subset cannot be read off from the per-reason values in isolation; interactions between volumes and averages across reasons make it non-decomposable.


### Mode 2: Search by Predicates

The ground-truth answer is a semantically meaningful group, defined by a predicate of the form `(A op B) AND/OR ...` where `A`, `B` are attributes or constants and `op` is a comparison operator. The task is to find the predicate that best characterizes the group.

#### Task: Trend Spike Diagnosis

**Problem:** Find the set of predicates on non-trend columns that explains a spike in a trend metric.

**Data:** Each row is a sales transaction with a time dimension, categorical attributes, and numeric attributes.

| month | region | category | price | discount | revenue |
|-------|--------|----------|-------|----------|---------|
| ...   | ...    | ...      | ...   | ...      | ...     |

**Solution:** Sweep over all predicates `p` (e.g., `region = 'X'`, `category = 'Y'`, `price < t`, `discount > t`); for each, scope the trend query to that subgroup:

```sql
SELECT month, SUM(revenue) AS total_revenue
FROM sales
WHERE {p}
GROUP BY month
ORDER BY month
```

The predicate `p` that isolates the spike explains the anomaly.

---

## GROUP BY {cols}

Sweep over grouping column sets with other parts fixed.

### Task: Load Balancing Rule Discovery

**Problem:** Find a set of at most k attributes to group requests by, such that the resulting groups have the most balanced request counts.

**Data:** Each row is a request with many categorical/numeric attributes.

| request_id | region | service | cluster | server_type | provider |
|------------|--------|---------|---------|-------------|----------|
| ...        | ...    | ...     | ...     | ...         | ...      |


**Solution:** Sweep over all column subsets of size ≤ k; for each candidate set `{cols}`, measure load balance across groups:

```sql
SELECT {cols}, COUNT(*) AS cnt
FROM requests
GROUP BY {cols}
```

The column set that minimizes variance of `cnt` across groups is the recommended partition key.

---

## HAVING {rows}

Sweep over post-aggregation filter conditions with other parts fixed.

This sweeping scheme augment [WHERE {rows} Mode 2](#mode-2-search-by-predicates): search of predicates involve aggregation functions over groups.

---

## ORDER BY {cols}

Sweep over sort keys with other parts fixed.

---

## LIMIT k

Sweep over the cutoff value k with other parts fixed.

---

## SELECT {agg}

Sweep over aggregate expressions with other parts fixed.

### Task: Correlated Metric Discovery

**Problem:** Given a spike in one reference metric, find other metrics with similar temporal behavior that may indicate the root cause.

**Data:** Each row is a daily server snapshot with scope attributes and many numeric metric columns (thousands).

| date | service | region | response_time | cpu_usage | error_rate | ... |
|------|---------|--------|---------------|-----------|------------|-----|
| ...  | ...     | ...    | ...           | ...       | ...        | ... |

**Solution:** Fix WHERE, GROUP BY, and column `c`; keep `AVG(response_time)` as the reference; sweep over all aggregation functions `{agg}` (e.g., `AVG`, `MAX`, `SUM`, `PERCENTILE_90`) applied to `c`:

```sql
SELECT date, AVG(response_time), {agg}(c)
FROM server_metrics
WHERE service = 'Image Search' AND region = 'Russia'
GROUP BY date
ORDER BY date
```

The `agg` whose time series for `c` most closely matches `AVG(response_time)` reveals how `c` relates to the spike. Then, sweeping over `c` determines which columns exhibit similar temporal behavior, indicating the likely reason for the trend in `AVG(response_time)` over time.
