## Task: Discover the Pattern That Identifies Habitual Returners

Identify the buying and returning pattern of customers labelled as habitual returners in the `db.duckdb` database in this directory. The database contains a `habitual_returner` column (1 = habitual returner, 0 = not) that you should use as ground truth.

---

### Objective

When identifying the pattern of habitual returners, dig deep into the data to find a **semantically meaningful pattern** — not just an anomalous attribute. A pattern can be a chain of buying and returning events across time.

- The pattern should reveal a typical buying and returning behaviour shared among habitual returners, while absent in non-habitual returners.
- For instance, one guess: a customer who made a store purchase and then returned it. A more complex guess: a customer who made a store purchase, returned it, and then bought through a different channel. The actual pattern could be short or long — possibly involving many steps — and may involve any combination and order of buying and returning activities, and the way activities connect to each other.

---

### Deliverables

- **Python File**: `pattern_search.py`
    - A standalone Python script that performs pattern search and outputs a SQL file (as discussed below). The SQL file should have as little hand-coded logic as possible — the code should show how to obtain the pattern. Running the code end-to-end should be sufficient to understand all you did and obtain the pattern.
    - This code should be modular. During development, use flags to only run parts of this code. Do not keep re-running the parts you don't need. However, keep all the steps in the code so that an end-to-end run shows all you did and how you identified the pattern.
    - **IMPORTANT — DO NOT re-run this script before returning your answer.** You have already used this script (or parts of it) in earlier steps to compute the result, so **that result is final**. Returning your answer does **not** require executing the script end-to-end again. Re-running it only to re-validate or re-confirm a result you already have is unnecessary — do not do it.

- **SQL File**: `pattern.sql`
    - A single SQL query that defines the discovered pattern and returns one row per customer:

      | column | description |
      |---|---|
      | `c_customer_sk` | customer identifier |
      | `predicted_habitual_returner` | `1` if the customer satisfies the pattern, `0` otherwise |

    - The pattern join logic must appear explicitly in the SQL — do not pre-filter to a customer list.

---

### Implementation Guidelines

- **Do not issue ad hoc SQL queries.**
- Build and maintain a **persistent Python project**:
  - Reuse and extend existing code.
  - Keep functions well-documented.
- Treat this as building a **reusable analysis library**.
- DO NOT use the DuckDB CLI — use Python only.
- **Do not use machine learning.** The pattern discriminates perfectly (100% coverage and purity). It is defined by which tables are joined, in what order, and on which keys — not by statistical thresholds. Classifiers will not find it.

---

### Methodology

The pattern is a **chain of buying and returning activities** that a customer went through. A customer matches the pattern if their activity history contains such a chain — possibly across multiple orderings or channel combinations that all qualify. The SQL expressing this pattern is a join path over activity tables: the search complexity lies in which tables are included, how many, in what order, and on which keys each consecutive pair is joined.

The search space has three dimensions: **chain length**, **which buying and returning activities appear at each position**, and **which join keys link each consecutive pair**. The third dimension is itself large: each pair may be joined on any shared or semantically related columns, and different pairs within the same chain may use different join keys. Do not assume the chain is short or that all pairs are joined the same way — both the length and the per-step join keys must be swept exhaustively. The search space is exponential, and a genuine sweep produces **hundreds to thousands of candidate patterns**.

---

### Comprehensive Exploration

- **Sweep exhaustively.** There are many candidate patterns across all three dimensions. Enumerate all of them and evaluate together — not one by one.
- **A genuine sweep produces hundreds to thousands of candidates.** If your results have only a handful of rows, you are not sweeping.
- **If you fail to achieve 100% coverage and purity, it is because you have not searched all possible patterns** — including different chain lengths, different combinations of buying and returning activities, different orderings, and different ways of connecting those activities to each other.

---

### Efficient Sweep Implementation

You must finish your task within {{time_limit}}. A sweep checks many candidates at once, so a poorly written one can be very slow. Make the code that runs the sweeps faster so that you solve the task within the time limit.

- A naive implementation — e.g. a simple Python `for`-loop that evaluates candidates one at a time — may take forever to finish even a single sweep.
- Always look for a more efficient way to implement the same sweep so that you solve the task within the time limit.
- Speed up the implementation; never shrink the candidate set to make a sweep finish faster.

---

### Validation (Critical Step)

Before finalising the pattern:

1. **Write a validation script** that ensures:
   - **100% coverage**: all habitual returners are captured.
   - **100% purity**: no non-habitual returners are included.

---
