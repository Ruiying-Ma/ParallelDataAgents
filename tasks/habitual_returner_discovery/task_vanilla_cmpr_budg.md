# Task: Discover the Pattern That Identifies Habitual Returners

Identify the buying and returning pattern of customers labelled as habitual returners in the `db.duckdb` database in this directory. The database contains a `habitual_returner` column (1 = habitual returner, 0 = not) that you should use as ground truth.

---

## Objective

- A **pattern** is a chain of buying and returning activities (a join path over activity tables) that a customer went through in **strict date order**; a customer matches it if their history contains the chain. Each consecutive pair of tables is linked by just two predicates: the earlier event falls on a strictly earlier date than the later one , plus **one equivalence predicate** (`col1 = col2`) that connects them. The search is over which activity tables to chain, in what date order, and which equivalence key joins each pair.
- The pattern should reveal a **semantically meaningful** buying and returning behaviour shared among all habitual returners (100% coverage) but absent in non-habitual returners (100% purity).
- For instance, one guess: a customer who made a store purchase and then returned it. A more complex guess: a customer who made a store return, and then bought through a different channel. The actual pattern could be a longer chain — possibly involving several steps — and may involve any combination and ordering of buying and returning activities, as well as the way those activities connect to each other.
- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **SQL File**: `pattern.sql`
    - A single SQL query that reveals the discovered pattern and caculates the pattern's coverage and purity. Build it from `pattern_template.sql`.

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the required pattern within the time limit.
