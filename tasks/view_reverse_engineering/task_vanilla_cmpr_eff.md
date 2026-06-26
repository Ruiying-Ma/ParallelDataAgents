## Task: Reverse-Engineer the View

Recover the single SQL `SELECT` statement that produced the target table `{{target}}`, using the `db.duckdb` database in this directory.

`{{target}}` is a **view**: it was produced by running **exactly ONE** SQL `SELECT` statement over the OTHER (base) tables in the same `db.duckdb` — no external data was used. Reconstruct that `SELECT` so that, run against the base tables, it reproduces `{{target}}` **exactly** — the same set of rows, with the same value in every column.

---

### Objective

Recover the **exact** `SELECT` that generates `{{target}}`. A complete answer recovers every element of the query:

- Additionally, **infer and describe what the view reports**: explain *what business question it answers*.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

### Deliverables

- **Python File**: `reverse_engineer.py`
    - A standalone Python script that performs the full reverse-engineering and outputs a SQL file (as discussed below). The SQL file should have as little hand-coded logic as possible — the code should show how each element of the query was identified. Running the code end-to-end should be sufficient to understand all you did and obtain the generating query.
    - This code should be modular. During your development, you can use flags to only run parts of this code. Do not keep rerunning the parts of the code you don't need. However, keep all the steps in the code so that an end-to-end run shows all you did and how you recovered the query.
    - **IMPORTANT — DO NOT re-run this script before returning your answer.** You have already used this script (or parts of it) in earlier steps to compute the result, so **that result is final**. Returning your answer does **not** require executing the script end-to-end again. Re-running it only to re-validate or re-confirm a result you already have is unnecessary — do not do it.

- **SQL File**: `view_query.sql`
    - Generate a SQL file that contains your answer.
    - It should be a single `SELECT` statement that, run against the base tables, reproduces `{{target}}` exactly.
    - It should clearly show:
        - The SQL that generate the view.
        - Validation that the result is an **exact match** to `{{target}}`: identical schema (the same columns, in the same order, with the same names and types) and identical data (the same set of rows, with the same value in every column — no missing, extra, or differing rows or values).
    - **SQL File Requirements**
        - It is a **single** `SELECT` statement.
        - Do not add extra columns, rows, or clauses beyond what the view contains.
        - The reconstruction must be **semantically meaningful** — a natural query that genuinely answers a real question, not one contrived to reproduce the rows.
        - IF YOU CANNOT REPRODUCE THE VIEW EXACTLY, you likely have not done a comprehensive search.

---

### Methodology

Suggested workflow:
1. Setup db connection
2. Potentially in a loop:
    1. Formulate hypotheses for candidate query elements
    2. Sweep candidates
    3. Reevaluate the candidate set:
        - If your reconstruction does not yet match `{{target}}`, it is likely you have not searched over enough candidate queries — broaden the search and retry.
3. Validate your answer: confirm the reconstruction reproduces `{{target}}` exactly, and describe what the view reports.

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
- To correctly recover the query, you should sweep over various candidate SQL queries rather than performing ad hoc one-by-one evaluation.
- **IMPORTANT:** Before writing any SQL query ask yourself: "Am I testing a hypothesis with this query?" If yes, instead of testing the hypotheses one by one, write down *all candidate clauses* first and evaluate all of them at once.

---

### Efficient Sweep Implementation

A sweep checks many candidates at once, so a poorly written one can be very slow. Make the code that runs the sweep fast.

- A naive implementation — e.g. a simple Python `for`-loop that evaluates candidates one at a time — may take forever to finish even a single sweep.
- Always look for a more efficient way to implement the same sweep.
- Speed up the implementation; never shrink the candidate set to make a sweep finish faster.

---

### Validation (Critical Step)

Before finalizing the answer:

1. **Write a validation script** that ensures:
   - **Exact match**: running `view_query.sql` against the base tables reproduces `{{target}}` exactly — identical schema (the same columns, in the same order, with the same names and types) and identical data (the same set of rows, with the same value in every column — no missing, extra, or differing rows or values).

2. Validate your final candidate against this script.

---

### Important Constraints

- **A single `SELECT` statement** — one statement producing `{{target}}`, not a multi-statement script.
- **Reproduce `{{target}}` exactly** — same rows, same values; no extra or missing columns, rows, or clauses.
- The reconstruction must be **semantically meaningful** — a natural query that genuinely answers a real question, not one contrived to reproduce the rows.
- **IF YOU CANNOT REPRODUCE THE VIEW EXACTLY, you likely have not done a comprehensive search.** Broaden the search over candidate queries before concluding that none reproduces the view.

---
