# Task: Reverse-Engineer the View

Recover the single SQL `SELECT` statement that produced the target table `{{target}}`, using the `db.duckdb` database in this directory.

`{{target}}` is a **view**: it was produced by running **exactly ONE** SQL `SELECT` statement over the OTHER (base) tables in the same `db.duckdb` — no external data was used. Reconstruct that `SELECT` so that, run against the base tables, it reproduces `{{target}}` **exactly** — the same set of rows, with the same value in every column.

---

## Objective

Recover the **exact** `SELECT` that generates `{{target}}`. A complete answer recovers every element of the query:
- The SQL statement must be **semantically meaningful and non-trivial**. For example, you must not hard-code the view's rows into the SQL query as predicate filters, which provides no useful insight. This example is not exhaustive: the data holds many other trivial SQLs that teach me nothing, and those do not count either.
- Infer and describe what the view reports: explain *what business question it answers*.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **SQL File**: `view_query.sql`
    - A SQL file with a single `SELECT` statement that, run against the base tables, reproduces `{{target}}` exactly.

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the SQL within the time limit.
