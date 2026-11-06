# Task: Reverse-Engineer the View

Recover the SQL that produces `sales_profile`, using the `db.duckdb` database in this directory.

---

## Objective

Recover the SQL that generates `sales_profile`. A complete answer recovers every element of the query:
- The SQL must run only on the base tables (i.e., the tables in `db.duckdb` other than `sales_profile`). The table it produces must reach a similarity score of at least 0.9 against `sales_profile`; that score is defined in `metric.sql`.
- The SQL must be **semantically meaningful and non-trivial**. For example, you must not hard-code the view's rows into the SQL query as predicate filters, which provides no useful insight. This example is not exhaustive: the data holds many other trivial SQLs that teach me nothing, and those do not count either.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **SQL File**: `view_query.sql`
    - A SQL file whose single query, run against the base tables, reproduces `sales_profile` (target similarity ≥ 0.9, as defined in `metric.sql`).

---

## Requirements

Search comprehensively for the SQL, but do so efficiently to minimize the time required to find it.
