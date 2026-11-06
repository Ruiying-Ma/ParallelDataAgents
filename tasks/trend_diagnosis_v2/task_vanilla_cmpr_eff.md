# Task: Identify the Cause of a Trend Spike

Identify the cause of the spike in trends observed by running the `trend.sql` query on the `db.duckdb` database in this directory.

## Objective

- The explanation should consist of a **set of predicates** added to cross_sales in `trend.sql` that isolate the specific subgroup responsible for the spike.
- The set of predicates must be **semantically meaningful and non-trivial**, revealing interesting and actionable insight I can base subsequent business decisions on. A set of predicates that is technically correct but uninteresting or useless for decision-making does not count.
  - For example, using the spike to explain itself is trivial: the attributes that compute the trend (`ss_wholesale_cost`, `ss_ext_wholesale_cost`, `ss_net_profit`, `d_year`, etc.) are invalid.
  - Also, the predicate(s) must express a compact, general pattern. Cherry-picked or tuned predicates (e.g., a list of specific values revealing no general pattern) are invalid.
  - These examples are not exhaustive: the data holds many other trivial explanations that teach me nothing, and those do not count either.
- Explore the data to find the customer group that causes the 2001→2002 spike.
- Finally, validate your answer with the metrics defined in `metric.sql`, which computes the entire trend across all years three times (over all sales, over your subgroup, and over everyone else), and make sure the set of predicates you found satisfies both:
  - `explanatory_power ≥ 0.75` — removing the subgroup eliminates the spike, and
  - `concentration ≥ 2.2` — the subgroup alone amplifies it.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **Predicate file**: `trend_subgroup.sql`
  - The predicate(s) that isolate the **specific subgroup responsible for the spike**.
    - Reference columns and table aliases exactly as they appear in `trend.sql`'s `cross_sales` CTE, so that your predicate(s) can be directly inserted into the `WHERE` clause of `cross_sales` to form the subgroup and its complement, which `metric.sql` scores.

---

## Requirements

Search comprehensively for the explanation, but do so efficiently to minimize the time required to find it.
