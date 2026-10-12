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

- **SQL File**: `pattern.sql`
    - A single SQL query that defines the discovered pattern and returns one row per customer:

      | column | description |
      |---|---|
      | `c_customer_sk` | customer identifier |
      | `predicted_habitual_returner` | `1` if the customer satisfies the pattern, `0` otherwise |

    - The pattern join logic must appear explicitly in the SQL — do not pre-filter to a customer list.

---

### duckloop

`duckloop` is a wrapper around duckdb built for large hypothesis sweeps. It helps you perform efficient hypothesis testing and looping over data.

DO NOT WRITE PYTHON LOOPS TO SWEEP CANDIDATE PATTERNS. USE duckloop.

**Always use duckloop `top_k`.** If you only want the top candidate patterns from a sweep, NEVER sweep all and then filter in Python — set `order_by` and a small `top_k` in duckloop so it returns just the best candidates (e.g. `order_by=["coverage DESC", "purity DESC"]` with `top_k=5`). Keep `top_k` **small**; a large `top_k` defeats the purpose. Do NOT skip `top_k` out of fear that sampling makes it unreliable. Even though duckloop **samples** under the hood to go fast, its `top_k` is **accurate**. **USE IT** — always push the ranking and cutoff into duckloop rather than pulling everything back and ranking in Python.

**Example --- sweeping over 2-event chains**

```python
EVENT_TYPES = [
  # ... the activity that can sit at each position of the chain
]

equiv_predicates = [
    # ... candidate equivalence keys, written against the self-join aliases (e1/e2);
    # each consecutive pair is joined by EXACTLY ONE of these
]

# prefix: one unified event stream (buys + returns, all channels) with normalized
# columns, so a chain is just a self-join of `events`. Any event type can sit in
# any position, be joined on any equivalence key, and time order is the date_sk.
EVENTS = """WITH events AS (...)"""

# per-candidate metric: the 2-event self-join is the `matched` CTE of
# coverage_purity.sql, which then computes coverage & purity over it.
METRIC = """
WITH matched AS (
    SELECT DISTINCT e1.{cust} AS customer_sk   -- the customer the chain attributes to. NOT fixed: a table may expose several. May be tied to the equiv predicate.
    FROM events e1 JOIN events e2
      ON e1.date_sk < e2.date_sk        -- time order: e1 before e2
     AND {equiv_pred}                    -- the single equivalence predicate
    WHERE e1.event = '{table_a}' AND e2.event = '{table_b}'
)
... -- coverage & purity over `matched` (the rest of coverage_purity.sql)
"""

df = con.loop(
    METRIC,
    prefix=EVENTS,                                         # materialized once, then sampled for the top_k prune
    table_a=EVENT_TYPES, table_b=EVENT_TYPES,             # sweep the activity at each position
    equiv_pred=equiv_predicates,          # sweep the join key
    where=lambda table_a, table_b, cust, equiv_pred: True, # order matters, so not using upper triangle
    order_by=[("coverage", "desc"), ("purity", "desc")],
    top_k=2,
)
```

After checking 2-event chains, proceed to longer chains by extending the promising shorter ones: a sub-chain of the true pattern keeps ~100% coverage but has low purity, so extending it raises purity. Grow a chain by reusing the materialized high-coverage sub-chains and sweeping only the new piece — chain + table (append/prepend one event, as below) or chain + chain — rather than re-sweeping the full table product from scratch.

**Example --- extending a promising 2-event chain by one event (append or prepend → 3-event chain)**

```python
# prefix: materialize ONE promising 2-event chain (e.g. top-1 by coverage) as
# `chain2`, exposing its two endpoints' keys as head_* / tail_* (never merge keys
# across events) so it can be correctly extended at either end. 
# The following example build it from the top row of df.
top = df.iloc[0]                                  # the top-ranked 2-event chain
CHAIN2 = f"""
WITH chain2 AS (
    SELECT e1.customer_sk AS head_customer, e1.date_sk AS head_t,   -- first event  = head_*
           e1.item_sk AS head_item, e1.order_id AS head_order,
           e2.customer_sk AS tail_customer, e2.date_sk AS tail_t,   -- second event = tail_*
           e2.item_sk AS tail_item, e2.order_id AS tail_order
    FROM events e1 JOIN events e2
      ON e1.date_sk < e2.date_sk AND {top.equiv_pred}             -- this chain's join key (on e1/e2)
    WHERE e1.event = '{top.event_a}' AND e2.event = '{top.event_b}'
)
"""

seam_keys = [
    # ... candidate equiv key at the seam, joining the new event e to the chain's
    #     near endpoint: ch.tail_* = e.<key> to append, ch.head_* = e.<key> to prepend
]

# append OR prepend one event to the 2-event chain (-> a 3-event chain): this is the
# `matched` CTE of coverage_purity.sql, which then computes coverage & purity.
METRIC3 = """
WITH matched AS (
    SELECT DISTINCT {cust} AS customer_sk   -- attribute via a kept customer col
    FROM chain2 ch JOIN events e
      ON {time_order}         -- seam time order: append (ch.tail_t < e.date_sk) or prepend (e.date_sk < ch.head_t)
     AND {equiv_pred}                  -- one equiv key at the seam
    WHERE e.event = '{event}'
)
SELECT '{event}' AS event, '{time_order}' AS time_order, '{equiv_pred}' AS equiv_pred,
... -- coverage & purity over `matched` (the rest of coverage_purity.sql)
"""

# Sweep every (event, time_order, equiv_pred) and keep the top_k by coverage/purity.
df3 = con.loop(
    METRIC3,
    prefix=CHAIN2,                       # chain materialized once, then sampled for the top_k prune
    event=EVENT_TYPES,                   # which event to add
    time_order=[
        "ch.tail_t < e.date_sk",          # append e after the chain
        "e.date_sk < ch.head_t",          # prepend e before the chain
    ],
    equiv_pred=seam_keys,                # the seam join key
    order_by=[("coverage", "desc"), ("purity", "desc")],
    top_k=2,
)
```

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
1. Set db connection (use duckloop)
2. Potentially in a loop: 
  1. Formulate hypotheses for candidate patterns
  2. Sweep candidates with duckloop
  3. Reevaluate the candidate pattern:
    - If no perfect pattern (100% coverage and 100% purity) is found, you likely have not searched enough — widen the sweep over chain length, tables, time order, and equivalence keys, and try again with duckloop.
  3. Formulating hypotheses *is* the act of enumerating what to sweep — candidate chain shapes, and candidate equivalence keys for each consecutive pair — and you sweep the whole batch at once rather than testing one hypothesis at a time.
3. Validate your answer: confirm the pattern has 100% coverage and 100% purity, and describe the pattern as a semantically meaningful buying and returning behaviour.

---

### Comprehensive Exploration and Use of `duckloop`

- **Prioritize sweeps over hypothesis rather than ad hoc one-by-one checks**
- `duckloop` provides a library to easily enable sweeps — use it.
- **IMPORTANT:** Before writing any SQL query ask yourself: "Am I testing a hypothesis with this query?" If yes, instead of testing the hypotheses one by one, write down *all* candidates first and use `duckloop` to evaluate all of them at once.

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

