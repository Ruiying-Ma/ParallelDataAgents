## Task: Find the Most Complementary Product Pair

Your goal is to find the pair of items `{X*, Y*}` (distinct `i_item_sk` values) that maximizes the **temporal-gap similarity** over all customers who purchased both.

To compute similarity, you can run `similarity.sql` on the `db.duckdb` database in this directory.

---

### Background

#### The Metric

The similarity is the mean of four factors, each in [0, 1]:

```
sim(X, Y) = (coverage + proximity + occasion_rate + channel_consistency) / 4
```

| factor | definition |
|--------|-----------|
| `coverage` | Jaccard similarity of buyer sets: `n_shared / (n_X + n_Y − n_shared)`. Penalises pairs that share only a few customers relative to their full buyer bases. |
| `proximity` | `1 / (1 + mean_min_gap_days)`. For each shared customer we cross-join their X-events with Y-events, take the nearest-neighbour gap per event, and average. Approaches 1 when purchases cluster on the same days. |
| `occasion_rate` | Fraction of shared customers whose closest X–Y gap is 0 days — i.e., they bought both items on the same day at least once. Rewards pairs routinely bought on the same shopping trip. |
| `channel_consistency` | Fraction of (X-event, Y-event) cross-pairs (within shared customers) using the same retail channel (store / catalog / web). Rewards items purchased together in the same shopping context. |

A score near 1.0 requires broad customer overlap, tight purchase timing, frequent same-day co-purchases, and consistent channel usage — all at once. If no customer purchased both items, `similarity = 0`.

---

### Query

`similarity.sql` computes `sim(X, Y)` for a given pair. Replace `{X}` and `{Y}` with `i_item_sk` integer values before running.

The query returns a single row:

| column               | description                                                                 |
|----------------------|-----------------------------------------------------------------------------|
| `item_x`             | i_item_sk of item X                                                         |
| `item_y`             | i_item_sk of item Y                                                         |
| `n_shared_customers` | number of customers who purchased both items                                |
| `mean_min_gap_days`  | average per-event minimum gap in days; 0 when `n_shared_customers = 0`   |
| `coverage`           | Jaccard of buyer sets; 0 when `n_shared_customers = 0`                   |
| `proximity`          | `1 / (1 + mean_min_gap_days)`; 0 when `n_shared_customers = 0`           |
| `occasion_rate`      | fraction of shared customers with a same-day purchase; 0 when `n_shared_customers = 0` |
| `channel_consistency`| fraction of cross-pairs in the same channel; 0 when `n_shared_customers = 0` |
| `similarity`         | mean of the four factors above; 0 when `n_shared_customers = 0`             |

To evaluate a candidate pair (X, Y):
1. Replace `{X}` and `{Y}` with the candidate `i_item_sk` values.
2. Run the query; record `similarity`.

---

### Objective

Find the unordered pair `{X*, Y*}` (distinct `i_item_sk` values, `X* ≠ Y*`) that maximizes `sim(X, Y)` over all item pairs in the database:

```
{X*, Y*} = argmax_{X ≠ Y} sim(X, Y)
```

Report `X*`, `Y*`, their `similarity` score, `mean_min_gap_days`, and `n_shared_customers`.

---

### Deliverables

- **Python File**: `similarity_search.py`
    - A standalone Python script that performs the search and outputs a CSV file (see below). The script should show how `{X*, Y*}` was found. Running it end-to-end should reproduce the result.
    - Keep the script modular; use flags to skip completed stages during development, but retain all stages so an end-to-end run shows the full search.
    - **IMPORTANT — DO NOT re-run this script before returning your answer.** You have already used this script (or parts of it) in earlier steps to compute the result, so **that result is final**. Returning your answer does **not** require executing the script end-to-end again. Re-running it only to re-validate or re-confirm a result you already have is unnecessary — do not do it.

- **CSV File**: `best_pair.csv`
    - The output of running `similarity.sql` with `{X}` = X* and `{Y}` = Y*.
    - Contains a single data row with columns: `item_x`, `item_y`, `n_shared_customers`, `mean_min_gap_days`, `similarity`.

---

### Implementation Guidelines

- **Do not issue ad hoc SQL queries.**
- Build and maintain a **persistent Python project**:
  - Reuse and extend existing code.
  - Keep functions well-documented.
- Treat this as building a **reusable analysis library**.
- DO NOT use the duckdb CLI — use Python only.

---

### Comprehensive Exploration

- **Prioritize sweeps over ad hoc checks**
- To correctly identify `{X*, Y*}`, you should try to sweep over various possible pairs rather than performing ad hoc one by one evaluation. 
- **IMPORTANT:** Before writing any SQL query ask yourself: "Am I testing a hypothetical pair with this query?" If yes, instead of testing pairs one by one, enumerate *all candidate pairs* first and evaluate them all at once.

---

### Efficient Sweep Implementation

You must finish your task within {{time_limit}}. A sweep checks many candidates at once, so a poorly written one can be very slow. Make the code that runs the sweeps faster so that you solve the task within the time limit.

- A naive implementation — e.g. a simple Python `for`-loop that evaluates candidates one at a time — may take forever to finish even a single sweep.
- Always look for a more efficient way to implement the same sweep so that you solve the task within the time limit.
- Speed up the implementation; never shrink the candidate set to make a sweep finish faster.

---

### Validation (Critical Step)

Before finalizing `{X*, Y*}`, validate:

1. The `similarity` value in `best_pair.csv` is correct — i.e., it equals `(coverage + proximity + occasion_rate + channel_consistency) / 4` as defined by `similarity.sql`.
2. Both `X*` and `Y*` exist in the `item` table and `X* ≠ Y*`.

---
