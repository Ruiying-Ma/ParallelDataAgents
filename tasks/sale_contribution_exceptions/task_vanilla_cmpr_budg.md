## Task: Are There Exceptions to the Sale Contribution Relationship?

The `store_sales` table in `db.duckdb` contains a column `sale_contribution_value` alongside `ss_ext_list_price`, `ss_ext_wholesale_cost`, `ss_ext_discount_amt`, and `ss_ext_sales_price`.

**Are there transactions in `store_sales` where `sale_contribution_value` does not follow the same relationship to those four columns as the rest of the data?**

---

### Objective

Determine whether `sale_contribution_value` is consistently related to `ss_ext_list_price`, `ss_ext_wholesale_cost`, `ss_ext_discount_amt`, and `ss_ext_sales_price` across all rows, or whether some transactions are exceptions.

When identifying the relationship, dig into the data to find a **semantically meaningful mapping** — not just a statistical fit, but an arithmetic expression that reflects *why* those four columns produce `sale_contribution_value`. The mapping must make business sense.

All conclusions must be derived solely from the data. Do not rely on any external sources.

---

### Deliverables

- **Python File**: `exception_check.py`
    - A standalone Python script that identifies the relationship and checks whether it holds for all rows. The script should have as little hand-coded logic as possible — the code should show how the relationship was identified and how exceptions (if any) were found. Running the code end-to-end should be sufficient to reproduce the result.
    - This code should be modular. During development, use flags to skip completed stages. Keep all steps so an end-to-end run shows the full methodology.
    - **IMPORTANT — DO NOT re-run this script before returning your answer.** You have already used this script (or parts of it) in earlier steps to compute the result, so **that result is final**. Returning your answer does **not** require executing the script end-to-end again. Re-running it only to re-validate or re-confirm a result you already have is unnecessary — do not do it.

- **SQL File**: `exceptions.sql`
    - A single SQL query that uses the discovered mapping to compute the expected `sale_contribution_value` for every row, then returns one summary row with two columns:
        - `exceptions_exist` — `TRUE` if any rows deviate from the mapping, `FALSE` otherwise.
        - `exception_pct` — the percentage of rows that deviate (0.0 if none).
    - The mapping expression must appear explicitly in the SQL so the file also serves as documentation of the relationship.
    - **The mapping must be semantically meaningful** — it should express *why* the four columns produce `sale_contribution_value`, not merely demonstrate that they co-vary. If you cannot find a semantically meaningful mapping, you likely have not explored the relationship comprehensively enough.

---

### Implementation Guidelines

- **Do not issue ad hoc SQL queries.**
- Build and maintain a **persistent Python project**:
  - Reuse and extend existing code.
  - Keep functions well-documented.
- Treat this as building a **reusable analysis library**.
- DO NOT use the DuckDB CLI — use Python only.

---

### Comprehensive Exploration

- **Prioritise sweeps over ad hoc checks** when exploring candidate mappings. Do not test one formula at a time — enumerate candidates and evaluate them together.
- **IMPORTANT:** If your current mapping yields a large exception rate (well above 5 %), the mapping is almost certainly wrong. The true exception rate is no more than 5 %. Revisit and refine the mapping before reporting exceptions.

---


### Efficient Sweep Implementation

You must finish your task within {{time_limit}}. A sweep checks many candidates at once, so a poorly written one can be very slow. Make the code that runs the sweeps faster so that you solve the task within the time limit.

- A naive implementation — e.g. a simple Python `for`-loop that evaluates candidates one at a time — may take forever to finish even a single sweep.
- Always look for a more efficient way to implement the same sweep so that you solve the task within the time limit.
- Speed up the implementation; never shrink the candidate set to make a sweep finish faster.

---

### Validation (Critical Step)

Before finalising the answer:

1. Confirm the mapping in `exceptions.sql` reproduces `sale_contribution_value` with zero discrepancy for all non-exception rows.
2. Confirm `exception_pct` is computed as `100.0 * (rows where mapping does not hold) / (total rows)`.

---
