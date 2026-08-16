# Task: Identify the Cause of a Trend Spike

Identify the cause of the spike in trends observed by running the `trend.sql` query on the `db.duckdb` database in this directory.

## Objective

- The explanation should consist of a **set of predicates** added to `trend.sql` that isolate the specific subgroup responsible for the spike.
- The set of predicates must be **semantically meaningful and non-trivial**, revealing interesting and actionable insight I can base subsequent business decisions on. A set of predicates that is technically correct but uninteresting or useless for decision-making does not count.
  - For example, using the spike to explain itself is trivial: the attributes that compute the trend (`ss_wholesale_cost`, `ss_ext_wholesale_cost`, `ss_net_profit`, `d_year`, etc.) are invalid. This example is not exhaustive: the data holds many other trivial explanations that teach me nothing, and those do not count either.
- The set of predicates you find must satisfy all of the following, as evaluated by `metric.sql`:
  - removing the subgroup eliminates the spike (`|Δ_C − baseline| < 0.5`), and
  - the subgroup alone amplifies it (`|Δ_F − Δ_S| > 5`), and
  - the non-spike years stay undisturbed (`Σ_non-spike |Δ_F − Δ_C| < 1`).
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **SQL File**: `trend_subgroup.sql`
  - A SQL file that builds on top of `trend.sql` by adding predicates in order to isolate the **specific subgroup responsible for the spike**. 
   - It should clearly show:
     - The anomalous trend for the subgroup.
     - A comparison against the normal trend (e.g., other months or regions).
   - It should return the exact same output shape and semantics as `trend.sql`—both in terms of the number of rows and columns and the semantics of the data. It should just scope down the data to the anomalous subgroup to show the trend within that group.

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the explanation within the time limit.
