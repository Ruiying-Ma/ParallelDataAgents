# Task: Identify the Correlated Columns

Identify the most correlated pair of columns, using the `db.duckdb` database in this directory.

---

## Objective

Find the pair of columns that is most correlated. The most correlated pair is expected to have a Pearson correlation of at least 0.8.

**What the pair must be:**
- Exactly TWO columns that physically exist in the database — one on each side. Do not synthesize a column by combining several.
- At most ONE column may be aggregated; the other must be a raw value. Never aggregate both.
- **Semantically meaningful and non-trivial.** The two columns must measure genuinely different quantities whose correlation is interesting and actionable — it should provide real insight I can base subsequent business decisions on. A pair that is technically correlated but uninteresting or useless for decision-making does not count.
    - For example, surrogate keys (`*_sk`), identifiers (`*_id` / `*_number`), and date/time columns (calendar-date, clock-time, or timestamp, including date/time surrogate keys) yield only trivial correlations, so never use them as a correlated column — keys are used solely for joining. (A numeric duration or count is NOT a date/time column.) These examples are not exhaustive: the data holds many other trivial correlations that clear the Pearson threshold yet teach me nothing, and those do not count either.

**Where the columns may live:**
- They may be in different tables and require joins/aggregation.
- The same two columns can be joined along multiple paths (different foreign keys or intermediate tables) that yield very different correlations.

**How many entities the correlation must cover:**
- The correlation must span at least 10,000 **distinct entities** at the grain the columns describe — i.e., the join key defining that grain must take 10,000+ distinct values. This keeps the correlation statistically meaningful and reliable: a high correlation over only a handful of entities is statistical noise I cannot act on, not the dependable insight required above. 
- Do not meet this threshold trivially with a fan-out join: joining a small table to a large one merely duplicates the small table's rows, so the count grows without adding any genuinely distinct entities — the correlation is still based on just a few, and remains statistical noise.

- All conclusions must be derived solely from the dataset. Do not rely on any external sources.

---

## Deliverables

- **SQL File**: `correlated_pairs.sql`
    - A SQL file that calculates the size and Pearson correlation of your pair, which must be at least 10,000 and 0.8, respectively.

---

## Requirements

You must complete the task within {{time_limit}}. Be as comprehensive as possible to find the target pair within the time limit.