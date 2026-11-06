# Task: Discover the Pattern That Identifies Habitual Returners

Identify the buying and returning pattern of customers labelled as habitual returners in the `db.duckdb` database in this directory. The database contains a `habitual_returner` column (1 = habitual returner, 0 = not) that you should use as ground truth.

---

## Objective

- A **pattern** is a chain of buying and returning activities (a join path over activity tables) that a customer went through in **strict date order**; a customer matches it if their history contains the chain. Each consecutive pair of tables is linked by just two predicates: the earlier event falls on a strictly earlier date than the later one , plus **one equivalence predicate** (`col1 = col2`) that connects them. In addition, **exactly one** consecutive pair of the chain must occur **within 10 days**: the later event's date is at most 10 days after the earlier one's (`later_date_sk - earlier_date_sk <= 10`; one `date_sk` per day). The search is over which activity tables to chain, in what date order, which equivalence key joins each pair, and which pair carries the 10-day window.
- The pattern should reveal a **semantically meaningful** buying and returning behaviour shared among habitual returners (**at least 99% coverage**) but absent in non-habitual returners (100% purity).
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **SQL File**: `pattern.sql`
    - A single SQL query that reveals the discovered pattern and caculates the pattern's coverage and purity. Build it from `pattern_template.sql`.

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the required pattern within the time limit.
