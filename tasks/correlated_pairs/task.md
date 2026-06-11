## Task: Identify the Correlated Columns

Identify the most correlated pair of columns, using the `db.duckdb` database in this directory.

---

### Objective

Find the pair of columns that is most correlated. The most correlated pair is expected to have a Pearson correlation of at least 0.8.

- The correlated pair must consist of exactly TWO columns that physically exist in the database — one column on each side of the correlation. You must **not** build a correlated quantity by combining several columns.
- The two columns may be in different tables and may require joins and aggregation.
- The same two columns can be joined along multiple paths (different foreign keys or intermediate tables) that yield very different correlations.
- Ignore any pair where either column is a surrogate key (`*_sk`), an identifier (`*_id` / `*_number`), or a date/time column. Here a "date/time column" means a calendar-date, clock-time, or timestamp column (including date/time surrogate keys) — a numeric duration or count is NOT a date/time column. Keys are used only in the join, never as the correlated columns.
- The correlation must be computed over at least 10,000 **distinct entities** — 10,000+ rows that each represent a *different* entity at the grain the two columns describe. You may **not** inflate this count with a fan-out join: joining a small table to a large one merely duplicates its rows and adds no information. Equivalently, the join key defining the correlation grain must take at least 10,000 distinct values.
- **At most ONE of the two columns may be aggregated**; the other column must be used as a raw value. You must **not** aggregate both columns.
- The pair must be **semantically meaningful** — there must be a real reason the two columns are correlated, not a coincidental match.
- Additionally, **infer and describe the correlation**: explain *how* the two columns are correlated (e.g., how they are joined, what aggregation function relates them).
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

### Deliverables

- **Python File**: `correlation_discovery.py`
    - A standalone Python script that performs the full correlated-pair discovery and outputs the SQL file described below. The SQL file should have as little hand-coded logic as possible — the code should show how the correlated columns were identified. Running the code end-to-end should be sufficient to understand everything you did and to obtain the correlated pair.
    - This code should be modular. During development, you can use flags to run only parts of the code. Do not keep rerunning the parts you don't need. However, keep all the steps in the code so that an end-to-end run shows everything you did and how you identified the correlated columns.

- **SQL File**: `correlated_pairs.sql`
    - Generate a SQL file that supports your answer.
    - It should pair the correlated columns together via joins and aggregation and show that they are closely correlated.
    - It should clearly show:
        - the correlation spans at least 10,000 distinct join-key values at the correlation grain (not a row count inflated by fan-out duplication of a small table);
        - the two columns are closely correlated.
    - **SQL File Requirements**
        - The correlation must be between **exactly two columns** that exist in the database — one column on each side, with at most one of them aggregated and the other used as-is. Do not combine multiple columns into a correlated value.
        - Do not include extra columns when computing the correlation; keys are used only in the join, not as the correlated columns.
        - The correlation must be **semantically meaningful** and non-trivial — not primary keys, foreign keys, identifiers, or date and time columns.
        - IF YOU CANNOT FIND A HIGHLY CORRELATED PAIR, you likely have not done a comprehensive search; the best pair's Pearson correlation should be at least 0.8.

---

### duckloop

`duckloop` is a wrapper around DuckDB built for large hypothesis sweeps. It helps you perform efficient hypothesis testing and looping over data.

DO NOT WRITE PYTHON LOOPS TO SWEEP CANDIDATE PAIRS. USE duckloop.

**Always use duckloop `top_k`.** If you only want the top candidate pairs from a sweep, NEVER sweep all and then filter in Python — set `order_by` and a small `top_k` in duckloop so it returns just the best candidates (e.g., `order_by=["correlation DESC"]` with `top_k=5`). Keep `top_k` **small**; a large `top_k` defeats the purpose. Do NOT skip `top_k` out of fear that sampling makes it unreliable. Even though duckloop **samples** under the hood to go fast, its `top_k` is **accurate**. **USE IT** — always push the ranking and cutoff into duckloop rather than pulling everything back and ranking in Python.

---

### Methodology

Suggested workflow:
1. Set up the database connection (use duckloop).
2. Potentially in a loop:
    1. Formulate hypotheses for candidate pairs.
    2. Sweep the candidates using duckloop.
    3. Reevaluate the candidate set:
        - If no highly correlated pair is found, it is likely that you have not yet tried enough columns, joins, and aggregations — try more using duckloop
3. Validate your answer: confirm it is the highest correlation, confirm the correlation spans at least 10,000 distinct entities (not fan-out-duplicated rows), and describe the correlation.

---

### Implementation Guidelines

- **Do not issue ad hoc SQL queries.**
- Build and maintain a **persistent Python project**:
  - Reuse and extend existing code.
  - Keep functions well-documented.
- Treat this as building a **reusable analysis library**.
- DO NOT USE DuckDB CLI commands — use Python only.

---

### Comprehensive Exploration and Use of `duckloop`

- **Prioritize sweeps over hypotheses rather than ad hoc checks.**
- To correctly identify the correlated columns, sweep over candidate column pairs and various ways to join and aggregate them, rather than performing ad hoc one-by-one evaluation.
- `duckloop` provides a library to easily enable sweeps — use it.
- **IMPORTANT:** Before writing any SQL query, ask yourself: "Am I testing a hypothesis with this query?" If yes, instead of testing hypotheses one by one, write down *all candidate column pairs* first and use `duckloop` to evaluate all of them at once.

---

### Validation (Critical Step)

Before finalizing the answer:

1. **Write a validation script** that ensures:
   - **exactly two columns**: the answer correlates two existing database columns, not a value built by combining several;
   - **large base**: the correlation spans at least 10,000 distinct entities (distinct join-key values at the correlation grain), not a row count inflated by fan-out duplication of a small table;
   - **at most one aggregated**: at most one of the two columns is aggregated; the other is a raw value (aggregating both sides is disallowed);
   - **close correlation**: the pair is the most correlated pair of columns.

2. Validate your final candidate against this script.

---

### Important Constraints

- **Exactly two columns.** The answer correlates exactly two existing database columns — never a value engineered by combining several columns — with all other columns used only as join keys.
- **No key (`*_sk`), identifier (`*_id` / `*_number`), or date/time column** in the column pair.
- **At most one aggregated.** At most one of the two columns may be aggregated (the other must be a raw value).
- The correlation must be **semantically meaningful** — not just "the two columns happen to correlate," but with an explanation of *why* they correlate.
- **IF YOU CANNOT FIND A HIGHLY CORRELATED PAIR, you likely have not done a comprehensive sweep.** The best pair's Pearson correlation should be at least 0.8, so expand the sweep, try more pairs with more joins and aggregations, and retry before concluding with a weakly correlated pair as the result.

---
