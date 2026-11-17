# Task: Identify the Cause of a Trend Spike

Identify the cause of the spike in the trend, as defined by `trend.sql`, using the `db.duckdb` database in this directory.

## Objective

- The spike is itself a shift in the trend, and a shift is explained by a shift: the cause is a subgroup of `cross_sales` whose shift over time drives the spike — captured as **a set of predicates** added to `cross_sales` in `trend.sql`. For instance, a jump in a city's average water bill can come from the households whose home changed from apartment to house.
- The set of predicates must be **semantically meaningful and non-trivial**, revealing interesting and actionable insight I can base subsequent business decisions on. A set of predicates that is technically correct but uninteresting or useless for decision-making does not count.
  - For example, using the spike to explain itself is trivial: using the attributes that compute the trend (`ss_wholesale_cost`, `ss_ext_wholesale_cost`, `ss_net_profit`, `d_year`, etc.) is invalid.
  - Also, the predicate(s) must express a compact, general shift pattern. Cherry-picked or tuned predicates (e.g., a list of specific values revealing no general shift pattern) are invalid.
  - These examples are not exhaustive: the data holds many other trivial explanations that teach me nothing, and those do not count either.
- The set of predicates you find must satisfy both of the following, as evaluated by `metric.sql`:
  - `explanatory_power ≥ 0.8` — removing the subgroup undergoing the shift eliminates the spike, and
  - `concentration ≥ 3.5` — the subgroup alone amplifies the spike.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **Predicate file**: `trend_subgroup.sql`
  - The predicate(s) that isolate the **specific subgroup whose shift drives the spike**.

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the explanation within the time limit.
