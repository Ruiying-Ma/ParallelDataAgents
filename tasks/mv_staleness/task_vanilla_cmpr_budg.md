## Task: Identify Materialized View Staleness

Determine whether the materialized view described in `mat_view.txt`, which is generated from some unknown SQL query over the remaining tables in `db.duckdb` in this directory, is stale or not. That is, identify inconsistency between the materialized view and the remaining tables, if there is any.

A materialized view is stale if rerunning the unknown SQL query over the remaining tables generates a view with exactly the same schema but different data.

---

### Objective

Determine whether the materialized view is stale or not.

- You need to infer how the materialized view is generated (i.e., the SQL) by understanding the semantics of schemas and data in the database. The SQL should have **interpretable real-world meaning**.
- You need to use the inferred SQL to validate your claim of whether the materialized view is stale or not
- If the view is stale, you need to find the cause from the remaining tables and the affected stale data in the view.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

### Deliverables

- **Python File**: `staleness_discovery.py`
    - A standalone Python script that performs the full staleness discovery and outputs a SQL file (as discussed below). The SQL file should have as little hand-coded logic as possible — the code should show how the materialized view is originally generated, with interpretable real-world meaning. Running the code end-to-end should be sufficient to understand all you did and obtain your conclusion of staleness of the materialized view.
    - This code should be modular. During your development, you can use flags to only run parts of this code. Do not keep rerunning the parts of the code you don't need. However, keep all the steps in the code so that an end-to-end run shows all you did and how you inferred the SQL and identified staleness.
    - **IMPORTANT — DO NOT re-run this script before returning your answer.** You have already used this script (or parts of it) in earlier steps to compute the result, so **that result is final**. Returning your answer does **not** require executing the script end-to-end again. Re-running it only to re-validate or re-confirm a result you already have is unnecessary — do not do it.

- **SQL File**: `mv_generation.sql`
    - Generate a SQL file that supports your answer.
    - It should show how the materialized view is originally generated from the remaining tables in the database.
    - It should clearly show:
        - either the materialized view is the same as running the SQL over the current remaining tables in the database, or
        - the materialized view is different from running the SQL over the current remaining tables in the database.
    - **SQL File Requirements**
        - Generate a table with exactly the same schema as that of the materialized view.
        - The SQL must be **semantically meaningful** — it generates useful statistics and insights from the data that will be used in real-world settings.
        - IF YOU CANNOT FIND A VALID SQL, you likely have not done a comprehensive search.


---

### Methodology

Suggested workflow:
1. Setup db connection
2. Potentially in a loop:
    1. Formulate hypotheses for candidate SQL and/or inconsistency between the materialized view and the remaining data.
    2. Sweep candidates
    3. Reevaluate the candidate set:
        - If no exact SQL is found, it is possible you have not joined enough tables or considered all semantically meaningful SQLs — expand the join and the query and retry.
3. Validate your answer: confirm same view schema, confirm your determination of staleness, confirm the data that cause the staleness and the data in the view that are affected, if stale.

---

### Implementation Guidelines

- **Do not issue ad hoc SQL queries.**
- Build and maintain a **persistent Python project**:
  - Reuse and extend existing code.
  - Keep functions well-documented.
- Treat this as building a **reusable analysis library**.
- DO NOT USE duckdb CLI commands — use Python only.

---

### Comprehensive Exploration

- **Prioritize sweeps over hypothesis rather than ad hoc checks**
- To correctly identify the correct SQL and determine staleness, you should sweep over various candidate hypotheses rather than performing ad hoc one-by-one evaluation.
- **IMPORTANT:** Before writing any SQL query ask yourself: "Am I testing a hypothesis with this query?" If yes, instead of testing the hypotheses one by one, write down *all candidate hypotheses* first and evaluate all of them at once.

---

### Efficient Sweep Implementation

You must finish your task within {{time_limit}}. A sweep checks many candidates at once, so a poorly written one can be very slow. Make the code that runs the sweeps faster so that you solve the task within the time limit.

- A naive implementation — e.g. a simple Python `for`-loop that evaluates candidates one at a time — may take forever to finish even a single sweep.
- Always look for a more efficient way to implement the same sweep so that you solve the task within the time limit.
- Speed up the implementation; never shrink the candidate set to make a sweep finish faster.

---

### Validation (Critical Step)

Before finalizing the answer:

1. **Write a validation script** that ensures:
   - **Same schema**: the schema of the view generated from your SQL is the same as that of the materialized view.
   - **Validate staleness claim**: your claim about staleness is consistent with whether the generated view matches the materialized view or not.
   - **If the view is stale — validate the identified cause and affected data**: the rows produced by your SQL that differ from the materialized view match exactly the affected data you identified, and those differences correspond to the causing data in the remaining tables.

2. Validate your final candidate against this script.

---

### Important Constraints

- **The SQL that generates the materialized view must be semantically meaningful** — it derives useful statistics or insights over data that people are interested about in real world applications.
- **The schema produced by your SQL must match the materialized view**. If there is any staleness, it must come from values in the tables, not the schemas.
- **IF YOU CANNOT FIND A VALID SQL, you likely have not done a comprehensive cross-table sweep.** Expand the join and retry before concluding no SQL exists.

---
