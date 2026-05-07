## Task: Identify the Functional Dependency

Identify the **smallest set of attributes** that functionally determines the target attribute specified in `fd_query.txt`, using the `db.duckdb` database in this directory.

A set of attributes X **functionally determines** attribute Y (X → Y) if and only if any two rows that agree on all attributes in X also agree on Y — i.e., the values of X uniquely determine the value of Y.

---

### Objective

Find the **smallest** attribute set X such that X → target holds exactly over the data. Smallest means globally minimal: among all valid determinant sets, the returned set must have the fewest attributes.

- The determinant attributes **may span multiple tables**.
- **Do not include primary keys or foreign keys** in the determinant set — such trivially unique identifiers make the determination trivial and are not a valid answer.
- **Do not include attributes that lack interpretable real-world meaning** in the determinant set — only semantically meaningful attributes are valid.
- Additionally, **infer and describe the mapping function**: explain *how* the determinant attributes map to the target values (e.g., a formula, a lookup, a categorical rule).
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

### Deliverables

- **Python File**: `fd_discovery.py`
    - A standalone Python script that performs the full FD discovery and outputs a SQL file (as discussed below). The SQL file should have as little hand-coded logic as possible — the code should show how the determinant attributes were identified. Running the code end-to-end should be sufficient to understand all you did and obtain the functional dependency.
    - This code should be modular. During your development, you can use flags to only run parts of this code. Do not keep rerunning the parts of the code you don't need. However, keep all the steps in the code so that an end-to-end run shows all you did and how you identified the determinant attributes.

- **SQL File**: `fd_determinant.sql`
    - Generate a SQL file that supports your answer.
    - It should SELECT the determinant attributes and the target attribute (with appropriate table joins if needed), GROUP BY the determinant attributes, and show that each group maps to exactly one distinct target value.
    - It should clearly show:
        - The determinant attributes and the target attribute for each unique combination.
        - Validation that the FD holds: every group has exactly one distinct target value (e.g., `COUNT(DISTINCT target) = 1` for all groups).
    - **SQL File Requirements**
        - Include all determinant attributes needed for the FD.
        - Do not include extra attributes beyond the smallest determinant set.
        - The determinant attributes must be **semantically meaningful** — not primary keys, foreign keys, or opaque identifiers.
        - IF YOU CANNOT FIND A VALID FD, you likely have not done a comprehensive search.

---

### duckloop_fd

`duckloop_fd` is a wrapper around duckdb built for functional dependency analysis. It helps you  perform efficient hypothesis testing and looping over data. It has built-in optimizations for easier column/parameter sweeps.

DO NOT WRITE PYTHON LOOPS TO SWEEP CANDIDATE ATTRIBUTE SETS. USE duckloop_fd.

---

### Methodology

Suggested workflow:
1. Setup db connection (use duckloop_fd)
2. Materialize needed tables---create a new duckdb database with materiliazed tables
3. Potentially in a loop:
    1. Formulate hypotheses for candidate determinant attributes 
    2. Sweep candidates using duckloop_fd
    3. Reevaluate the candidate set:
        - If no exact FD is found (violations > 0 for all candidates), it is possible you have not joined enough tables or considered all semantically meaningful columns — expand the join and retry
4. Validate your answer: confirm zero violations, confirm the returned set is the smallest (among all valid determinant sets, no smaller set exists), and describe the mapping function

---

### Implementation Guidelines

- **Do not issue ad hoc SQL queries.**
- Build and maintain a **persistent Python project**:
  - Reuse and extend existing code.
  - Keep functions well-documented.
- Treat this as building a **reusable analysis library**.
- DO NOT USE duckdb CLI commands — use Python only.

---

### Comprehensive Exploration and Use of `duckloop_fd`

- **Prioritize sweeps over hypothesis rather than ad hoc checks**
- To correctly identify the determinant attributes, you should sweep over various candidate attribute sets rather than performing ad hoc one-by-one evaluation.
- `duckloop_fd` provides a library to easily enable sweeps — use it.
- **IMPORTANT:** Before writing any SQL query ask yourself: "Am I testing a hypothesis with this query?" If yes, instead of testing the hypotheses one by one, write down *all candidate attribute sets* first and use `duckloop_fd` to evaluate all of them at once.

---

### Validation (Critical Step)

Before finalizing the answer:

1. **Write a validation script** that ensures:
   - **Zero violations**: every unique combination of determinant values maps to exactly one target value.
   - **Smallest set**: no proper subset of the determinant set also achieves zero violations, and no alternative set with fewer attributes works.

2. Validate your final candidate against this script.

---

### Important Constraints

- **No PKs or FKs** in the determinant set.
- **Determinant attributes must be semantically meaningful** — attributes whose values are opaque or lack interpretable real-world meaning are not valid determinants.
- The mapping function must be **semantically meaningful** — not just "these columns happen to co-vary" but an explanation of *why* they determine the target.
- **IF YOU CANNOT FIND A VALID FD, you likely have not done a comprehensive cross-table sweep.** Expand the join and retry before concluding no FD exists.

---
