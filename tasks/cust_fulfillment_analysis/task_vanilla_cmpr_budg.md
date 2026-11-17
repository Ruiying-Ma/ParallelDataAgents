# Task: Identify the Functional Dependency

Identify the **smallest set of attributes** that functionally determines the target attribute `ss_cust_fulfillment`, using the `db.duckdb` database in this directory.

- `ss_cust_fulfillment` is a customer's fulfillment rating for a single store visit — one score per `ss_ticket_number` (one receipt). I want to learn what functinoally determines it, to inform subsequent business decisions.
- A set of attributes X **functionally determines** attribute Y (X → Y) if and only if any two rows that agree on all attributes in X also agree on Y — i.e., the values of X uniquely determine the value of Y.

---

## Objective

Find the **smallest** attribute set X such that X → target holds exactly over the data. Smallest means **globally minimal**: among all valid determinant sets, the returned set must have the fewest attributes.

- The determinant attributes **may span multiple tables**.
- The functional dependency must be **semantically meaningful and non-trivial** — the determinant attributes must reveal an FD that is interesting and actionable, providing real insight I can base subsequent business decisions on. An FD that is technically correct but uninteresting or useless for decision-making does not count.
    - For example, surrogate keys (`*_sk`) and identifiers (`*_id` / `*_number`, such as `ss_ticket_number`, and others) yield only trivial FDs, so never use them as determinant attributes — keys are used solely for joining. These examples are not exhaustive: the data holds many other trivial FDs that teach me nothing, and those do not count either.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables


- **SQL File**: `fd_determinant.sql`
    - A SQL file that names the minimal determinant set and demonstrates it determines the target — build it from `fd_determinant_template.sql`.

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the required set within the time limit.
