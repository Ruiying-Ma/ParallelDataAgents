## Task: Identify the Functional Dependency

Identify the **smallest set of attributes** that functionally determines the target attribute {{target}}, using the `db.duckdb` database in this directory.

A set of attributes C **functionally determines** target attribute t (C → t) if and only if any two rows that agree on all attributes in C also agree on t — i.e., the values of C uniquely determine the value of t.

---

### Objective

Find the **smallest** attribute set C such that C → target holds exactly over the data. Smallest means globally minimal: among all valid determinant sets, the returned set must have the fewest attributes.

- The determinant attributes **may span multiple tables**.
- **Do not include primary keys or foreign keys** in the determinant set — such trivially unique identifiers make the determination trivial and are not a valid answer.
- **Do not include attributes that lack interpretable real-world meaning** in the determinant set — only semantically meaningful attributes are valid.
- Additionally, **infer and describe the mapping function**: explain *how* the smallest determinant attributes map to the target values using a SQL query Q: Q(C) = t.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

### Deliverables

- **Python File**: `fd_discovery.py`
    - A standalone Python script that performs the full FD discovery and outputs a SQL file (as discussed below). The SQL file should have as little hand-coded logic as possible — the code should show how the determinant attributes were identified. Running the code end-to-end should be sufficient to understand all you did and obtain the functional dependency.
    - This code should be modular. During your development, you can use flags to only run parts of this code. Do not keep rerunning the parts of the code you don't need. However, keep all the steps in the code so that an end-to-end run shows all you did and how you identified the determinant attributes.

- **SQL File**: `fd_determinant.sql`
    - Generate a SQL file that correctly maps C to t.
    - For each row, it should output: the determinant attributes C, the original target value t, the derived value t' (computed from C via the SQL mapping), and a column is_eq indicating whether t' equals t. This allows the FD to be reproduced and validated.
    - It should clearly show:
        - Applying the SQL to C generates a single column that is exactly the same as t.
    - **SQL File Requirements**
        - Include all determinant attributes needed for the FD.
        - Do not include extra attributes beyond the smallest determinant set.
        - The determinant attributes must be **semantically meaningful** — not primary keys, foreign keys, or opaque identifiers.
        - The SQL must be **semantically meaningful** to explain why C determines t.
        - IF YOU CANNOT FIND A VALID FD, you likely have not done a comprehensive search.

---

### duckloop

`duckloop` is a wrapper around duckdb built for functional dependency analysis. It helps you perform efficient hypothesis testing and looping over data. It has built-in optimizations for easier column/parameter sweeps.

DO NOT WRITE PYTHON LOOPS TO SWEEP CANDIDATE ATTRIBUTE SETS. USE duckloop.

---

### Methodology

Suggested workflow:
1. Set up the db connection (use duckloop).
2. Repeat until the globally smallest determinant set is confirmed:
    1. Formulate hypotheses for candidate determinant attributes.
    2. Sweep candidates using duckloop.
    3. Reevaluate the candidate set:
        - If no exact FD is found (violations > 0 for all candidates), you may not have joined enough tables or considered all semantically meaningful columns — expand the join and retry.
        - If a valid C is found (zero violations), verify that no set with fewer attributes also achieves zero violations. If a smaller valid set exists, continue searching with those smaller candidates.
3. Derive the SQL mapping: once the smallest valid C is confirmed, write a SQL expression Q(C) = t that computes t from C. This becomes `fd_determinant.sql`.
4. Validate your answer: confirm that t' equals t for every row, that no proper subset of C achieves zero violations, and that no alternative set with fewer attributes works. **The goal is the globally smallest C — not just any valid determinant.**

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

- **Prioritize sweeping over hypotheses rather than ad hoc checks**
- To correctly identify the determinant attributes, you should sweep over various candidate attribute sets rather than performing ad hoc one-by-one evaluation.
- `duckloop` provides a library to easily enable sweeps — use it.
- **IMPORTANT:** Before writing any SQL query, ask yourself: "Am I testing a hypothesis with this query?" If yes, instead of testing the hypotheses one by one, write down *all candidate attribute sets* first and use `duckloop` to evaluate all of them at once.

---

### Validation (Critical Step)

Before finalizing the answer:

1. **Write a validation script** that ensures:
   - **Exact match**: for every row, t' equals t (is_eq is True) — the SQL mapping from C reproduces the target with no exceptions.

2. Validate your final candidate against this script.

---

### Important Constraints

- **No PKs or FKs** in the determinant set.
- **Determinant attributes must be semantically meaningful** — attributes whose values are opaque or lack interpretable real-world meaning are not valid determinants.
- The **SQL mapping must be semantically meaningful**: it should express *why* C determines t, not merely demonstrate that they co-vary in the data.
- **C must be globally minimal**: no proper subset of C achieves zero violations, and no alternative set with fewer attributes achieves zero violations. Finding a valid FD is not enough — you must confirm it is the smallest one.
- **IF YOU CANNOT FIND A VALID FD, you likely have not done a comprehensive cross-table sweep.** Expand the join and retry before concluding no FD exists.

---
