# Task: Do Male and Female Customers Spend Differently?

Identify the different shopping patterns of male and female customers in the `db.duckdb` database in this directory.

---

## Objective

Find a combination of shopping-related attributes that, when used to group all transactions, reveals a **clear and consistent** difference in how male (M) and female (F) customers distribute their spending across the groups. Each attribute is "binned" into a binary 0/1 value for grouping — e.g., a continuous attribute split at a quantile, a categorical one partitioned into two sets of values, etc. — so k attributes give at most 2^k groups. "Spending" means `net_paid` pooled across **all sales channels** — store, catalog, and web — not any single channel in isolation.

- For each gender, compute the fraction of total `net_paid` in each group (one distribution per gender), then the two metrics defined in `metrics_template.sql`: `max_diff` and `TV` (Total Variation distance). The objective is a grouping with **`TV > 54` and `max_diff > 13`** (percentage points), so that **two distributions differ substantially and consistently across all groups** — not just in one anomalous group.
- The grouping attributes and their binning must be **semantically meaningful and non-trivial** — they must reveal interesting and actionable insight that I can base subsequent business decisions on. Attributes that are technically correct but uninteresting or useless for decision-making do not count.
    - For example, using the same underlying attribute under two different binnings, or using a grouping attribute that is a gender column or derived from one (e.g. by binning), is trivial. Surrogate keys (`*_sk`) and identifiers (`*_id` / `*_number`) are also trivial. These examples are not exhaustive: the data holds many other trivial attributes and binnings that yield the difference yet teach me nothing, and those do not count either.
- A candidate attribute need not be a literal column. *Sales channel* (store vs. catalog vs. web) is itself a shopping-related attribute — even though there is no single "channel" column — so include it among the attributes you search.
- The binning must be data-derived: bin each attribute from its actual value distribution in the data.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **SQL File**: `shopping_attributes.sql`
    - A SQL file that, for each gender, computes the `net_paid` distribution across the discovered groups and reduces it to a **summary table** of two scalars: `max_diff` (largest per-group `|F_pct − M_pct|`) and `TV` (Total Variation distance = `0.5 × Σ|F_pct − M_pct|`).
    - **Build it from `metrics_template.sql`** (in this directory). **Pass thresholds: `max_diff > 13` and `TV > 54`.**

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the target pattern within the time limit.