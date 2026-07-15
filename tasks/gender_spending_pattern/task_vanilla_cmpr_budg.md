# Task: Do Male and Female Customers Spend Differently?

Identify the different shopping patterns of male and female customers in the `db.duckdb` database in this directory.

---

## Objective

Find a combination of shopping-related attributes that, when used to group all transactions, reveals a **clear and consistent** difference in how male (M) and female (F) customers distribute their spending across the groups. "Spending" means `net_paid` pooled across **all sales channels** — store, catalog, and web — not any single channel in isolation.

- For each gender, compute the fraction of total `net_paid` in each group (one distribution per gender), then the two metrics defined in `metrics_template.sql`: `max_diff` and `TV` (Total Variation distance). The objective is a grouping with **`TV > 95` and `max_diff > 45`** (percentage points), so that **two distributions differ substantially and consistently across all groups** — not just in one anomalous group.
- The grouping attributes and their binning must be **semantically meaningful and non-trivial** — they must reveal interesting and actionable insight that I can base subsequent business decisions on. Attributes that are technically correct but uninteresting or useless for decision-making do not count.
    - For example, using the same underlying attribute under two different binnings, or using a grouping attribute that is a gender column or derived from one (e.g. by binning), is trivial. Surrogate keys (`*_sk`) and identifiers (`*_id` / `*_number`) are also trivial. These examples are not exhaustive: the data holds many other trivial attributes and binnings that yield the difference yet teach me nothing, and those do not count either.
- A candidate attribute need not be a literal column. *Sales channel* (store vs. catalog vs. web) is itself a shopping-related attribute — even though there is no single "channel" column — so include it among the attributes you search.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

**Example** *(hypothetical coffee shop — not your database)*. Grouping by `ordered_via_app` (app vs. in-person, already binary) and `drink_price` (continuous, binned ≥ $5 → "premium" = 1 else 0) reveals a consistent gender difference (`F_pct`/`M_pct`/`diff` in pp; `F_pct` and `M_pct` each sum to 100 across groups):

| ordered_via_app | drink_price_premium | F_pct | M_pct | diff |
|:---------------:|:-------------------:|------:|------:|-----:|
| 0 (in-person)   | 0 (standard)        |  18.0 |  28.0 | 10.0 |
| 0 (in-person)   | 1 (premium)         |  32.0 |  22.0 | 10.0 |
| 1 (app)         | 0 (standard)        |  22.0 |  32.0 | 10.0 |
| 1 (app)         | 1 (premium)         |  28.0 |  18.0 | 10.0 |

Females concentrate spending on premium-in-person and standard-via-app; males show the opposite. The gap is consistent across all four groups — no single group drives it. Here `max_diff = 10.0` and `TV = 0.5 × (10+10+10+10) = 20.0` (pp). Since `drink_price` is continuous, part of the search is choosing how to bin it — different binnings expose different patterns.



---

## Deliverables

- **SQL File**: `shopping_attributes.sql`
    - A SQL file that, for each gender, computes the `net_paid` distribution across the discovered groups and reduces it to a **summary table** of two scalars: `max_diff` (largest per-group `|F_pct − M_pct|`) and `TV` (Total Variation distance = `0.5 × Σ|F_pct − M_pct|`).
    - **Build it from `metrics_template.sql`** (in this directory). **Pass thresholds: `max_diff > 45` and `TV > 95`.**

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the target pattern within the time limit.