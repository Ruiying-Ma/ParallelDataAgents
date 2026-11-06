# Task: Reverse-Engineer the View

Recover the SQL that produces `sales_profile`, using the `db.duckdb` database in this directory.

---

## Objective

Recover the SQL that generates `sales_profile`. A complete answer recovers every element of the query:
- The SQL must run only on the base tables (i.e., the tables in `db.duckdb` other than `sales_profile`). The table it produces must reach a similarity score of at least 0.98 against `sales_profile`; that score is defined in `metric.sql`. 
    - The scoring in `metric.sql` is **not** a set-membership check: it aligns the two tables row by row by joining on the `id` column and then compares the aligned rows cell by cell, so row order and any duplicate rows both matter and must be reproduced exactly.
- The SQL must be **semantically meaningful and non-trivial**. For example, you must not hard-code the view's rows into the SQL query as predicate filters, which provides no useful insight. This example is not exhaustive: the data holds many other trivial SQLs that teach me nothing, and those do not count either.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **SQL File**: `view_query.sql`
    - A SQL file whose single query, run against the base tables, reproduces `sales_profile` (target similarity ≥ 0.98, as defined in `metric.sql`).

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the SQL within the time limit.
