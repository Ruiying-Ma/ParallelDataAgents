## Task: Discover the Pattern That Identifies Habitual Returners

Identify the buying and returning pattern of customers labelled as habitual returners in the `db.duckdb` database in this directory. The database contains a `habitual_returner` column (1 = habitual returner, 0 = not) that you should use as ground truth.

---

### Objective

When identifying the pattern of habitual returners, dig deep into the data to find a **semantically meaningful pattern** — not just an anomalous attribute. A pattern is a union of chains of buying and returning events across time.

- The pattern should reveal a typical buying and returning behaviour shared among habitual returners but absent in non-habitual returners.
- For instance, one guess: a customer who made a store purchase and then returned it. A more complex guess: a customer who made a store purchase, returned it, and then bought through a different channel. The actual chains could be even longer — possibly involving many steps — and may involve any combination of buying and returning activities, as well as the way those activities connect to each other.

---

### Deliverables

- **Python File**: `pattern_search.py`
    - A standalone Python script that performs the pattern search and outputs a SQL file (as discussed below). The SQL file should have as little hand-coded logic as possible — the code should show how the pattern was obtained. Running the code end-to-end should be sufficient to understand all you did and to obtain the pattern.
    - This code should be modular. During development, use flags to run only parts of the code. Do not keep re-running the parts you don't need. However, keep all the steps in the code so that an end-to-end run shows all you did and how you identified the pattern.

- **SQL File**: `pattern.sql`
    - A single SQL query that defines the discovered pattern and returns one row per customer:

      | column | description |
      |---|---|
      | `c_customer_sk` | customer identifier |
      | `predicted_habitual_returner` | `1` if the customer satisfies the pattern, `0` otherwise |

    - The pattern join logic must appear explicitly in the SQL — do not pre-filter to a customer list.

---

### duckloop

`duckloop` is a wrapper around duckdb built for large hypothesis sweeps. It helps you perform efficient hypothesis testing and looping over data. It has built-in optimizations for easier column/parameter sweeps.

DO NOT WRITE PYTHON LOOPS TO SWEEP CANDIDATE CHAINS. USE duckloop.

{{trim_hint}}
---

### Implementation Guidelines

- **Do not issue ad hoc SQL queries.**
- Build and maintain a **persistent Python project**:
  - Reuse and extend existing code.
  - Keep functions well-documented.
- Treat this as building a **reusable analysis library**.
- DO NOT use the DuckDB CLI — use Python only.
- **Do not use machine learning.** The pattern discriminates perfectly (100% coverage and purity). It is defined by which tables are joined, how many, on which keys and predicates, and which such chains are unioned — not by statistical thresholds. Classifiers will not find it.

---

### Methodology

A **chain** is a sequence of buying and returning activities that a customer went through; a customer matches a chain if their activity history contains it. Each chain is a join path over activity tables: the search complexity lies in which tables are included, how many, and on which keys and predicates each consecutive pair is joined.

The search space has three dimensions: **chain length**, **which buying and returning activities appear at each position**, and **which join keys and predicates link each consecutive pair**. The third dimension is itself large: each consecutive pair may be joined on any joinable columns, and different pairs within the same chain may use different join keys and predicates. Do not assume the chain is short or that all pairs are joined the same way — both the length and the per-step join keys must be swept exhaustively. The search space is exponential, and a genuine sweep produces **hundreds to thousands of candidate chains**.

The pattern is generally a **union of several concrete chains**, so a customer is a predicted habitual returner if their history matches **any** chain in the union. A good way to find it: first identify chains that are **100% pure** (every customer a chain matches is a habitual returner), then take the union of pure chains that together reach **100% coverage**. That union is the pattern. Because the pattern *is* the union, the union must itself be **semantically meaningful** — a coherent set of related chains that together describe one behaviour, not an arbitrary collection of chains assembled just to reach 100% coverage.

Suggested workflow:
1. Set up the db connection (use duckloop).
2. Potentially in a loop: Formulate hypotheses and sweep them with duckloop in two stages. In every stage, formulating hypotheses *is* the act of enumerating what to sweep — candidate chain shapes, candidate join keys and predicates, and candidate unions — and you sweep the whole batch at once rather than testing one hypothesis at a time.

  **Stage 1 — find 100% pure chains (optimize for purity).** Start from short chains and extend them until you find chains that are 100% pure.
  1. First, sweep over **chain length** and **tables**. Each candidate here fixes a **chain shape**.
  2. Then, for each chain shape, sweep over the **join keys and predicates** — i.e. over the different concrete chains of that shape, which is where you check purity. Use `con.loop(...)` to **materialize each chain shape** (via the `prefix`) and sweep the join keys and predicates over that table. Every chain shape is materialized **permanently** and identified by its table, so it can be reused. Use duckloop **trimming** (`order_by purity DESC` + a small `top_k`) to filter a sweep cheaply: keep only the purest concrete chains instead of running all and filtering afterward.
  3. When extending a chain shape, do **not** rewrite the join from scratch — build on a shorter chain shape that was already materialized in a previous sweep. This saves join time.
  4. If you cannot find a 100% pure chain, you have either failed to sweep enough chain shapes (e.g. longer chains) or failed to sweep enough join keys and predicates. For any two tables, any joinable columns may serve as join keys or predicates.

  **Stage 2 — find the pattern with 100% coverage and 100% purity.** From all the 100% pure chains found in Stage 1, find how to reach 100% coverage by taking the **union** of some of them. That union is the pattern.

3. Validate your answer: confirm 100% coverage and 100% purity, and explain the pattern (the union of chains) as a coherent buying and returning behaviour.

---

### Comprehensive Exploration and Use of `duckloop`

- **Sweep exhaustively.** There are many candidate chains across all three dimensions. Enumerate all of them and evaluate them together — not one by one.
- **A genuine sweep produces hundreds to thousands of candidates.** If your results have only a handful of rows, you are not sweeping.
- `duckloop` provides a library to easily enable sweeps — use it.
- **If you fail to achieve 100% coverage and purity, it is because you have not searched all possible chains** — including different chain lengths, different combinations of buying and returning activities, and different ways of connecting those activities to each other.
- **IMPORTANT:** Before writing any SQL query ask yourself: "Am I testing a hypothesis with this query?" If yes, instead of testing the hypotheses one by one, write down *all candidate chains* first and use `duckloop` (`con.loop(...)`) to evaluate all of them at once.

---

### Validation (Critical Step)

Before finalising the pattern:

1. **Write a validation script** that ensures:
   - **100% coverage**: all habitual returners are captured.
   - **100% purity**: no non-habitual returners are included.

---
