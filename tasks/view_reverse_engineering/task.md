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

### duckloop

`duckloop` is a wrapper around duckdb built for large hypothesis sweeps. It helps you perform efficient hypothesis testing and looping over data. It has built-in optimizations for easier column/parameter sweeps.

DO NOT WRITE PYTHON LOOPS TO SWEEP CANDIDATE CLAUSES. USE duckloop.

**Always use duckloop `top_k`.** If you only want the top candidate attributes from a sweep, NEVER sweep all and then filter in Python — set `order_by` and a small `top_k` in duckloop so it returns just the best candidates (e.g. `order_by=["similarity DESC"]` with `top_k=5`). Keep `top_k` **small**; a large `top_k` defeats the purpose. Do NOT skip `top_k` out of fear that sampling makes it unreliable. Even though duckloop **samples** under the hood to go fast, its `top_k` is **accurate**. **USE IT** — always push the ranking and cutoff into duckloop rather than pulling everything back and ranking in Python.

---

### Methodology

Suggested workflow:
1. Setup db connection (use duckloop)
2. Potentially in a loop:
    1. Formulate hypotheses for candidate query elements
    2. Sweep candidates using duckloop
    3. Reevaluate the candidate set:
        - If your reconstruction does not yet match `{{target}}`, it is likely you have not searched over enough candidate queries — broaden the search and retry using duckloop.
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

### Comprehensive Exploration and Use of `duckloop`

- **Prioritize sweeps over hypothesis rather than ad hoc checks**
- To correctly recover the query, you should sweep over various candidate SQL queries rather than performing ad hoc one-by-one evaluation.
- `duckloop` provides a library to easily enable sweeps — use it.
- **IMPORTANT:** Before writing any SQL query ask yourself: "Am I testing a hypothesis with this query?" If yes, instead of testing the hypotheses one by one, write down *all candidate clauses* first and use `duckloop` to evaluate all of them at once.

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
