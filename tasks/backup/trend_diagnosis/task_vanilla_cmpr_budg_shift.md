# Task: Identify the Cause of a Trend Spike

Identify the cause of the spike in the trend, as defined by `trend.sql`, using the `db.duckdb` database in this directory.

## Objective

- The cause is a subgroup of `manufacturer_year_cost` whose shift over time drives the spike. You isolate it by **extending the `manufacturer_year_cost` query in `trend.sql`**: add the predicate(s) that define the subgroup, and — if a predicate needs a column that `manufacturer_year_cost` does not already join in — also add the join table(s) that supply it. For instance, a jump in a city's average water bill can come from the households whose home changed from apartment to house.
- The set of predicates must be **semantically meaningful and non-trivial**, revealing interesting and actionable insight I can base subsequent business decisions on. A set of predicates that is technically correct but uninteresting or useless for decision-making does not count.
  - For example, using the spike to explain itself is trivial: using the attributes that compute the trend (`ss_wholesale_cost`, `d_year`, etc.) is invalid.
  - Also, the predicate(s) must express a compact, general shift pattern. Cherry-picked or tuned predicates (e.g., a list of specific values revealing no general shift pattern) are invalid.
  - These examples are not exhaustive: the data holds many other trivial explanations that teach me nothing, and those do not count either.
- The subgroup you find must satisfy both of the following, as evaluated by `metric.sql`:
  - `explanatory_power ≥ 0.7` — removing the subgroup undergoing the shift eliminates the spike, and
  - `concentration ≥ 3.5` — the subgroup alone amplifies the spike.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **Subgroup query**: `trend_subgroup.sql`
  - Start from `trend.sql` and modify **only its `manufacturer_year_cost` CTE** so it computes the subgroup: add the join table(s) any predicate needs to the CTE's `FROM`, and the join/filter condition(s) to its `WHERE`. Leave everything else unchanged — the CTE name, its output columns, and the outer trend query. The result is a complete, runnable query with the same output shape as `trend.sql`.

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the explanation within the time limit.
