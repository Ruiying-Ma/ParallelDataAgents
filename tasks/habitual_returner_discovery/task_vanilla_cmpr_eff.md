## Task: Discover the Pattern That Identifies Habitual Returners

Identify the buying and returning pattern of customers labelled as habitual returners in the `db.duckdb` database in this directory. The database contains a `habitual_returner` column (1 = habitual returner, 0 = not) that you should use as ground truth.

---

### Objective

When identifying the pattern of habitual returners, dig deep into the data to find a **semantically meaningful pattern** — not just an anomalous attribute.

- A **pattern** is a chain of buying and returning activities (a join path over activity tables) that a customer went through in **strict time order**; a customer matches it if their history contains the chain. Each consecutive pair of events is linked by just two predicates: the earlier event happens before the later one (**time order**), plus **one equivalence predicate** (`col1 = col2`) that connects them. The search is over which activity tables to chain, in what time order, and which equivalence key joins each pair.
- The pattern should reveal a **semantically meaningful** buying and returning behaviour shared among all habitual returners (100% coverage) but absent in non-habitual returners (100% purity). See `coverage_purity.sql` in this directory for exactly how **coverage** and **purity** are defined.
- For instance, one guess: a customer who made a store purchase and then returned it. A more complex guess: a customer who made a store return, and then bought through a different channel. The actual pattern could be a longer chain — possibly involving several steps — and may involve any combination and ordering of buying and returning activities, as well as the way those activities connect to each other.

---

### Deliverables

- **Python File**: `pattern_search.py`
    - A standalone Python script that performs the pattern search and outputs a SQL file (as discussed below). The SQL file should have as little hand-coded logic as possible — the code should show how the pattern was obtained. Running the code end-to-end should be sufficient to understand all you did and to obtain the pattern.
    - This code should be modular. During development, use flags to run only parts of the code. Do not keep re-running the parts you don't need. However, keep all the steps in the code so that an end-to-end run shows all you did and how you identified the pattern.
    - **IMPORTANT — DO NOT re-run this script before returning your answer.** You have already used this script (or parts of it) in earlier steps to compute the result, so **that result is final**. Returning your answer does **not** require executing the script end-to-end again. Re-running it only to re-validate or re-confirm a result you already have is unnecessary — do not do it.

- **SQL File**: `pattern.sql`
    - A single SQL query that defines the discovered pattern and returns one row per customer:

      | column | description |
      |---|---|
      | `c_customer_sk` | customer identifier |
      | `predicted_habitual_returner` | `1` if the customer satisfies the pattern, `0` otherwise |

    - The pattern join logic must appear explicitly in the SQL — do not pre-filter to a customer list.

---

> **Caveat — choose `equiv_predicates` wisely; joins can run for a very long time.** A non-selective key makes the join explode: joining on a low-cardinality or widely-shared column pairs huge numbers of unrelated rows, and with the `date_sk <` ordering this blows up to billions of intermediate rows — a single such candidate can run for minutes. Don't blindly sweep every column; restrict the equiv keys to ones that are **semantically meaningful** for linking the specific tables/chains at hand.

---

### Implementation Guidelines

- **Do not issue ad hoc SQL queries.**
- Build and maintain a **persistent Python project**:
  - Reuse and extend existing code.
  - Keep functions well-documented.
- Treat this as building a **reusable analysis library**.
- DO NOT use the DuckDB CLI — use Python only.
- **Do not use machine learning.** The pattern discriminates perfectly (100% coverage and purity). It is defined by which tables are joined, how many, in what time order, and on which equivalence key each consecutive pair is joined — not by statistical thresholds. Classifiers will not find it.

---

### Methodology

Suggested workflow:
1. Set db connection
2. Potentially in a loop: 
  1. Formulate hypotheses for candidate patterns
  2. Sweep candidates
  3. Reevaluate the candidate pattern:
    - If no perfect pattern (100% coverage and 100% purity) is found, you likely have not searched enough — widen the sweep over chain length, tables, time order, and equivalence keys, and try again.
  3. Formulating hypotheses *is* the act of enumerating what to sweep — candidate chain shapes, and candidate equivalence keys for each consecutive pair — and you sweep the whole batch at once rather than testing one hypothesis at a time.
3. Validate your answer: confirm the pattern has 100% coverage and 100% purity, and describe the pattern as a semantically meaningful buying and returning behaviour.

---

### Comprehensive Exploration

- **Prioritize sweeps over hypothesis rather than ad hoc one-by-one checks**
- **IMPORTANT:** Before writing any SQL query ask yourself: "Am I testing a hypothesis with this query?" If yes, instead of testing the hypotheses one by one, write down *all* candidates first and evaluate all of them at once.

---

### Efficient Sweep Implementation

A sweep checks many candidates at once, so a poorly written one can be very slow. Make the code that runs the sweep fast.

- A naive implementation — e.g. a simple Python `for`-loop that evaluates candidates one at a time — may take forever to finish even a single sweep.
- Always look for a more efficient way to implement the same sweep.
- Speed up the implementation; never shrink the candidate set to make a sweep finish faster.

---

### Validation (Critical Step)

Before finalising the pattern:

1. **Write a validation script** that ensures:
   - **100% coverage**: all habitual returners are captured.
   - **100% purity**: no non-habitual returners are included.

---

### Important Constraints

1. **Time ordering.** Events in the chain must occur in strict time order; every consecutive pair carries a time-order predicate (earlier event before later one).
2. **One equivalence predicate per pair.** Apart from time order, each consecutive pair is joined by exactly one equivalence key (`col1 = col2`) — and that key must be semantically meaningful.
3. **No valid pattern found = sweep not wide enough.** If you can't reach 100% coverage and 100% purity, widen the sweep (chain length, tables, time order, equivalence keys) and retry before concluding none exists.

---

