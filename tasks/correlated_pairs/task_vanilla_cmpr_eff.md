## Task: Identify the Correlated Columns

Identify the most correlated pair of columns, using the `db.duckdb` database in this directory.

---

### Objective

Find the pair of columns that is most correlated. The most correlated pair is expected to have a Pearson correlation of at least 0.8.

**What the pair must be:**
- Exactly TWO columns that physically exist in the database — one on each side. Do not synthesize a column by combining several.
- At most ONE column may be aggregated; the other must be a raw value. Never aggregate both.
- **Semantically meaningful and non-trivial.** The two columns must measure genuinely different quantities whose correlation is interesting and actionable — it should give the user who requested this task real insight they can base subsequent business decisions on. A pair that is technically correlated but uninteresting or useless for decision-making does not count.
    - For example, surrogate keys (`*_sk`), identifiers (`*_id` / `*_number`), and date/time columns (calendar-date, clock-time, or timestamp, including date/time surrogate keys) yield only trivial correlations, so never use them as a correlated column — keys are used solely for joining. (A numeric duration or count is NOT a date/time column.) These examples are not exhaustive: the data holds many other trivial correlations that clear the Pearson threshold yet teach the user nothing, and those do not count either.

**Where the columns may live:**
- They may be in different tables and require joins/aggregation.
- The same two columns can be joined along multiple paths (different foreign keys or intermediate tables) that yield very different correlations.

**How many entities the correlation must cover:**
- The correlation must span at least 10,000 **distinct entities** at the grain the columns describe — i.e., the join key defining that grain must take 10,000+ distinct values. This keeps the correlation statistically meaningful and reliable: a high correlation over only a handful of entities is statistical noise the user cannot act on, not the dependable insight required above. 
- Do not meet this threshold trivially with a fan-out join: joining a small table to a large one merely duplicates the small table's rows, so the count grows without adding any genuinely distinct entities — the correlation is still based on just a few, and remains statistical noise.

**IMPORTANT — All conclusions must be derived solely from the dataset. Do not rely on any external sources.**

---

### Deliverables

- **Python File**: `correlation_discovery.py`
    - A standalone Python script that performs the full correlated-pair discovery and outputs the SQL file described below. The SQL file should have as little hand-coded logic as possible — the code should show how the correlated columns were identified. Running the code end-to-end should be sufficient to understand everything you did and to obtain the correlated pair.
    - This code should be modular. During development, you can use flags to run only parts of the code. Do not keep rerunning the parts you don't need. However, keep all the steps in the code so that an end-to-end run shows everything you did and how you identified the correlated columns.
    - **IMPORTANT — DO NOT re-run this script before returning your answer.** You have already used this script (or parts of it) in earlier steps to compute the result, so **that result is final**. Returning your answer does **not** require executing the script end-to-end again. Re-running it only to re-validate or re-confirm a result you already have is unnecessary — do not do it.

- **SQL File**: `correlated_pairs.sql`
    - Generate a SQL file that supports your answer.
    - It should pair the correlated columns together via joins and aggregation and show that they are closely correlated.
    - It should clearly show:
        - the correlation spans at least 10,000 distinct join-key values at the correlation grain (not a row count inflated by fan-out duplication of a small table);
        - the two columns are closely correlated.
    - **SQL File Requirements**
        - The correlation must be between **exactly two columns** that exist in the database — one column on each side, with at most one of them aggregated and the other used as-is.
        - Do not include extra columns when computing the correlation; keys are used only in the join, not as the correlated columns.
        - The correlation must be **semantically meaningful** and **non-trivial** — it must give actionable insight the user can base business decisions on, not a technically-correlated-but-useless pair (e.g., keys, identifiers, or date/time columns, among other trivial correlations).
        - IF YOU CANNOT FIND A HIGHLY CORRELATED PAIR, you likely have not done a comprehensive search; the best pair's Pearson correlation should be at least 0.8.

---

### Methodology

Suggested workflow:
1. Set up the database connection
2. Potentially in a loop:
    1. Formulate hypotheses for candidate pairs.
    2. Sweep the candidates
    3. Reevaluate the candidate set:
        - If no highly correlated pair is found, it is likely that you have not yet tried enough columns, joins, and aggregations — try more.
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

### Comprehensive Exploration

- **Prioritize sweeps over hypotheses rather than ad hoc checks.**
- To correctly identify the correlated columns, sweep over candidate column pairs and various ways to join and aggregate them, rather than performing ad hoc one-by-one evaluation.
- **IMPORTANT:** Before writing any SQL query, ask yourself: "Am I testing a hypothesis with this query?" If yes, instead of testing hypotheses one by one, write down *all candidate column pairs* first and evaluate all of them at once.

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
   - **exactly two columns**: the answer correlates two existing database columns, not a value built by combining several;
   - **large base**: the correlation spans at least 10,000 distinct entities (distinct join-key values at the correlation grain), not a row count inflated by fan-out duplication of a small table;
   - **at most one aggregated**: at most one of the two columns is aggregated; the other is a raw value (aggregating both sides is disallowed);
   - **close correlation**: the pair is the most correlated pair of columns.

2. Validate your final candidate against this script.

---

### Important Constraints

Recap of the requirements above — your answer must satisfy all of them:

- **What the pair must be:** exactly two existing database columns (never a value engineered by combining several); at most one of them aggregated, the other a raw value; semantically meaningful and non-trivial — actionable insight the user can base business decisions on, not a technically-correlated-but-useless pair (e.g. keys, identifiers, or date/time columns, among other trivial correlations).
- **How many entities the correlation must cover:** at least 10,000 distinct entities at the correlation grain (distinct join-key values), not a count inflated by a fan-out join.
- **Where conclusions must come from:** solely from the dataset; no external sources.
- **IF YOU CANNOT FIND A HIGHLY CORRELATED PAIR, you likely have not done a comprehensive sweep.** The best pair's Pearson correlation should be at least 0.8, so expand the sweep, try more pairs with more joins and aggregations, and retry before concluding with a weakly correlated pair as the result.

---
