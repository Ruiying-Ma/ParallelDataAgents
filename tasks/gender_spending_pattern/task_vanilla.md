# Task: Do Male and Female Customers Spend Differently?

Identify the different shopping patterns of male and female customers in the `db.duckdb` database in this directory.

---

## Objective

Find a combination of shopping-related attributes that, when used to group all transactions, reveals a **clear and consistent** difference in how male (M) and female (F) customers distribute their spending (`net_paid`) across the groups.

- For each gender, compute the fraction of total `net_paid` falling into each group — one distribution per gender.
- For each attribute, bin it into a binary attribute for group-by; the binning must be semantically meaningful.
- A meaningful grouping is one where the **two distributions differ substantially and consistently across all groups** — not just in one anomalous group.
- The grouping attributes must be **semantically meaningful shopping-related attributes**.

**Example** *(using a hypothetical coffee-shop database — not the database you are working with)*. Suppose you find that `ordered_via_app` (whether the order was placed through the mobile app vs. in-person, already binary) and `drink_price` (price per drink in dollars — a continuous column that you bin as ≥ $5 → "premium" = 1, < $5 → "standard" = 0) together reveal a consistent gender difference:

| ordered_via_app | drink_price_premium | F_pct | M_pct |  diff |
|:---------------:|:-------------------:|------:|------:|------:|
| 0 (in-person)   | 0 (standard)        | 18.0% | 28.0% | 10.0% |
| 0 (in-person)   | 1 (premium)         | 32.0% | 22.0% | 10.0% |
| 1 (app)         | 0 (standard)        | 22.0% | 32.0% | 10.0% |
| 1 (app)         | 1 (premium)         | 28.0% | 18.0% | 10.0% |

The spending pattern this reveals: **female customers concentrate a larger share of their spending on premium drinks ordered in-person and standard drinks ordered via the app, while male customers show the opposite preference.** The difference is consistent across all four groups — no single group drives the result. `max_diff = 10.0%`, `TV = 0.5 × (10+10+10+10)% = 20.0%`.

Note that `drink_price` is continuous — part of the search is deciding how to bin non-binary attributes (e.g., median split vs. a fixed threshold vs. quartiles). Different binning choices expose different patterns.

---

## Deliverables

- **Python File**: `distribution_diff_discovery.py`
    - You should generate a standalone Python script that performs the search and outputs a SQL file (as discussed below). The SQL file should have as little hand-coded logic as possible — the code should show how to obtain the shopping-related attributes that show different spending patterns. Running the code end-to-end should be sufficient to understand all you did and how you obtained the two different distributions.
    - This code should be modular. During your development, you can use flags to only run parts of this code. Do not keep rerunning the parts of the code you do not need. However, keep all the steps in the code so that an end-to-end run shows all you did and how you identified the shopping-related attributes.

- **SQL File**: `shopping_attributes.sql`
    - A SQL file that computes, for each gender, the `net_paid` distribution across the discovered groups, demonstrating the spending difference clearly.
    - It should produce two tables:
        1. A distribution table with one row per group and the following columns: the grouping attribute values (each binary: 0 or 1), `F_pct` (fraction of female net_paid in that group), `M_pct` (fraction of male net_paid in that group), and `diff` (absolute difference `|F_pct − M_pct|`).
        2. A summary table with two scalar metrics: `max_diff` (the largest `diff` across all groups) and `TV` (Total Variation distance = `0.5 × Σ|F_pct − M_pct|` summed over all groups).

---

## Implementation Guidelines

- **Do not issue ad hoc SQL queries.**
- Build and maintain a **persistent Python project**:
  - Reuse and extend existing code.
  - Keep functions well-documented.
- Treat this as building a **reusable analysis library**.
- Do not use the DuckDB command-line interface — use Python only.

---

## Comprehensive Exploration

**Sweep exhaustively.** A genuine sweep must cover **all three search dimensions**. Missing any dimension will cause the sweep to fail.

1. **Shopping attributes** — attributes can come from column values in any dimension table, or from which sales channel a transaction belongs to.

2. **Binning strategy** — for every non-binary attribute, the choice of how to binarize it is a search dimension. Explore multiple binning strategies per attribute.

3. **Combination depth** — the number of attributes to group by is itself a search dimension. Explore combinations of varying depths.

**A genuine sweep produces thousands to millions of candidates.** If your results have only a handful of rows, you are not sweeping. If you fail to achieve a maximum difference greater than 5 percentage points and a Total Variation distance greater than 50%, you have not fully covered the three dimensions above.

---

## Validation (Critical Step)

Before finalising the pattern:

1. **Write a validation script** that ensures:
   - The sum of fractions across groups for each gender equals 1.
   - **Maximum difference greater than 5 percentage points**: the maximum fraction difference between the two genders is at least 5 percentage points.
   - **Total Variation distance greater than 50%**: the Total Variation distance between the two gender distributions is at least 50%.

---
