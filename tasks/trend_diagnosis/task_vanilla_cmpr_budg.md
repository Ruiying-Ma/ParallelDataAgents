# Task: Identify the Cause of a Trend Spike

Identify the cause of the spike in trends observed by running the `trend.sql` query on the `db.duckdb` database in this directory.

## Objective

- The explanation should consist of a **set of predicates over other columns** that explains the spike, including all records contributing to the anomaly while excluding rows that are not part of the anomalous trend.
- When identifying the cause of an event, dig deep into the data to find a **semantically meaningful and non-trivial explanation**—not just an anomalous attribute. The explanation must reveal interesting and actionable insight I can base subsequent business decisions on. An explanation that is technically correct but uninteresting or useless for decision-making does not count.
  - For example, using the anomalous column to explain itself is trivial (e.g., if column `X` is anomalous, then predicates like `X > 50` or `X > Y` are **invalid**). This example is not exhaustive: the data holds many other trivial explanations that teach me nothing, and those do not count either.
- Example: Uber profits doubled because taxi fares increased in *Manhattan in January*. Here, *Manhattan* is the subgroup explaining the anomaly.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **SQL File**: `trend_subgroup.sql`
  - A SQL file that builds on top of `trend.sql` by adding predicates in order to isolate the **specific subgroup responsible for the spike**. 
   - It should clearly show:
     - The anomalous trend for the subgroup.
     - A comparison against the normal trend (e.g., other months or regions).
   - It should return the exact same output shape and semantics as `trend.sql`—both in terms of the number of rows and columns and the semantics of the data. It should just scope down the data to the anomalous subgroup to show the trend within that group.

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the explanation within the time limit.
