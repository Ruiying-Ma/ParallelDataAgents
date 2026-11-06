# Task: Identify the Cause of a Trend Spike

`trend.sql` produces a year-over-year trend of the average `net_paid` per sale across all sales channels (store, catalog, and web). The trend shows an anomalous spike from 2001 to 2002. Identify the cause of this spike. Use the `db.duckdb` database in this directory.

## Objective
- The cause can be captured as **a set of predicates** added to `sales` in `trend.sql`.
- The set of predicates must be **semantically meaningful and non-trivial**, revealing interesting and actionable insight I can base subsequent business decisions on. A set of predicates that is technically correct but uninteresting or useless for decision-making does not count.
  - For example, using the spike to explain itself is trivial: using the attributes that compute the trend (`net_paid`, the sale's quantity, `d_year`, other dates, attributes that serve as proxies for dates such as an item's version, etc.) is invalid.
  - Also, the predicate(s) must express a compact, general pattern. Cherry-picked or tuned predicates (e.g., a list of specific values revealing no general pattern) are invalid.
  - Any threshold on a numeric attribute must be data-derived: set it from the attribute's actual value distribution in the data.
  - These examples are not exhaustive: the data holds many other trivial explanations that teach me nothing, and those do not count either.
- Explore the data to find the cause of the 2001→2002 spike.
- Finally, validate your answer with the metrics defined in `metric.sql`, which computes the entire trend across all years three times (over all sales, over your subgroup, and over everyone else), and make sure the set of predicates you found satisfies both:
  - `explanatory_power ≥ 0.75` — removing the subgroup eliminates the spike, and
  - `concentration ≥ 2.2` — the subgroup alone amplifies the spike.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **Predicate file**: `trend_subgroup.sql`
  - The predicate(s) that isolate the **specific subgroup that causes the spike**.
    - Reference columns and table aliases exactly as they appear in `trend.sql`'s `sales` CTE, so that your predicate(s) can be directly inserted into the `WHERE` clause of `sales` to form the subgroup and its complement, which `metric.sql` scores.

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the explanation within the time limit.
