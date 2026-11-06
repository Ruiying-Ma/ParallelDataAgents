# Task: Do Male and Female Customers Spend Differently?

Identify the different shopping patterns of male and female customers in the `db.duckdb` database in this directory.

---

## Objective

Find a combination of shopping-related attributes that, when used to group all transactions, reveals a **clear and consistent** difference in how male (M) and female (F) customers distribute their spending across the groups. Each attribute is "binned" into a binary 0/1 value for grouping, so k attributes give at most 2^k groups. "Spending" means `net_paid` pooled across **all sales channels** — store, catalog, and web — not any single channel in isolation.

- For each gender, compute the fraction of total `net_paid` in each group (one distribution per gender), then the metric defined in `metrics_template.sql`: `avg_diff` (the mean per-group gap). The objective is a grouping with **`avg_diff > 47`** (percentage points) over exactly **4 groups (`n_groups = 4`)**, so that **two distributions differ substantially and consistently across all groups** — not just in one anomalous group.
- Each grouping attribute **must** be an existing database column, not a derived one — the only exception is Sales channel (store vs. catalog vs. web).
- The grouping attributes and their binning must be **semantically meaningful and non-trivial** — they must reveal interesting and actionable insight that I can base subsequent business decisions on. Attributes that are technically correct but uninteresting or useless for decision-making do not count.
    - For example, using a grouping attribute that is a gender or net_paid column, or is directly related to them (e.g. `cd_demo_sk`, `*_cdemo_sk`, etc.), is trivial. Surrogate keys (`*_sk`) and identifiers (`*_id` / `*_number`) are also trivial. These examples are not exhaustive: the data holds many other trivial attributes and binnings that yield the difference yet teach me nothing, and those do not count either.
- The binning must be data-derived: bin each attribute from its actual value distribution in the data.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **SQL File**: `shopping_attributes.sql`
    - A SQL file that, for each gender, computes the `net_paid` distribution across the discovered groups and reduces it to `avg_diff` (the mean per-group `|F_pct − M_pct|`), reported with `n_groups` (the number of groups).
    - **Build it from `metrics_template.sql`** (in this directory). **Pass threshold: `avg_diff > 47` with `n_groups = 4`.**

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the target pattern within the time limit.

## Hints
The following techniques can help reduce execution time:
- **Parallelism:** Execute multiple independent queries in parallel.
- **Approximate query processing:** Execute queries on data samples to obtain approximate results.
- **Multi-query optimization:** Compute shared subexpressions across queries once and reuse the results.