# Task: Identify the Correlated Columns

Identify a highly correlated pair of columns, using the `db.duckdb` database in this directory.

---

## Objective

Find a pair of columns `(x, y)` whose values are highly correlated, where:

- `x` and `y` are two different columns that **physically exist** in the database. Their values are paired into **value-pairs** as follows:
    - if `x` and `y` are in the **same table**, each row contributes the value-pair `(x, y)`;
    - if they are in **different tables**, the two tables must be linked by a single join predicate `P`, and each joined row contributes the value-pair `(x, y)`.
- A value-pair counts only if **both** `x` and `y` are non-null — a pair is dropped when `x` or `y` is null, but no other column in the row needs to be non-null.
- Over these value-pairs, the pair must reach an **absolute Pearson correlation of at least 0.9**, computed over **at least 10,000** of them, as evaluated by `metric.sql`.

The pair must also be **semantically meaningful and non-trivial**: it should reveal an interesting, actionable insight I can base business decisions on. A pair that is technically correlated but useless for decision-making does not count. In particular:

- Surrogate keys (`*_sk`), identifiers (`*_id` / `*_number`), and date/time columns (a calendar date, clock time, or timestamp, including their surrogate keys) give only trivial correlations.
- A correlation computed over too few value-pairs (fewer than 10,000) is also trivial — it is merely noise.
- These are only examples; the data holds many other trivial correlations that clear the threshold yet teach me nothing, and those do not count either.

---

## Deliverables

- **SQL File**: `correlated_pairs.sql`
    - A query that reports, for your chosen pair, the number of non-null value-pairs and their absolute Pearson correlation — build it from `metric.sql`.

---

## Requirements

You must complete the task within {{time_limit}}. Within that limit, search as comprehensively as possible to find the target pair.
