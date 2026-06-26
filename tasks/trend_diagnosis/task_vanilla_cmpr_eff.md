## Task: Identify the Cause of a Trend Spike

Identify the cause of the spike in trends observed by running the `trend.sql` query on the `db.duckdb` database in this directory.

### Objective

When identifying the cause of an event, dig deep into the data to find a **semantically meaningful explanation**—not just an anomalous attribute.

- The explanation should consist of a **set of predicates over other columns** that explain the spike.
- Example: Uber profits doubled because taxi fares increased in *Manhattan in January*. Here, *Manhattan* is the subgroup explaining the anomaly.

---

### Deliverables

- **Python File**: trend_discovery.py
    - You should generate a standalone python code that performs diagnosis and outputs a SQL file (as discussed below). The SQL file should have as little hand coded logic possilbe---the code should show how to obtain the anomoly. Running the code end-to-end should be sufficient to understand all you did and obtain the anomolous trend.
    - This code should be modular. During your developement, you can use flags to only run parts of this code. Do not keep reruning the parts of the code you don't need. However, keep all the steps in the code so that an end-to-end run shows all you did and how you identified the anomoly.
    - **IMPORTANT — DO NOT re-run this script before returning your answer.** You have already used this script (or parts of it) in earlier steps to compute the result, so **that result is final**. Returning your answer does **not** require executing the script end-to-end again. Re-running it only to re-validate or re-confirm a result you already have is unnecessary — do not do it.

- **SQL File**: trend_subgroup.sql
   - Generate a SQL file that supports your explanation.
   - The SQL should build on top of trend.sql (e.g., by adding a predicate) in order to isolate the **specific subgroup responsible for the spike**
   - It should clearly show:
     - The anomalous trend for the subgroup.
     - A comparison against the normal trend (e.g., other months or regions).
   - It should return the exact same output shape and semantics as trend.sql---both in terms of number of rows and columns, as well as semantics of the data. It should just be scoping down the data to the anomolous subgroup to show the trend within that group
   - **SQL File Requirements**
    - The SQL must be **comprehensive**:
      - Include all records contributing to the anomaly.
    - Avoid **false positives**:
      - Do not include rows that are not part of the anomalous trend.
    - IMPORTANT: **Do not use the anomalous column to explain itself.**
      - Example: If column `X` is anomalous, then predicates like `X > 50` or `X > Y` are **invalid**.
    - The explanation must rely on **other columns** and reflect a **semantically meaningful relationship**.
    - IF YOU CANNOT FIND A COLUMN THAT EXPLAINS THE ANSWER, IT IS POSSIBLE YOU HAVEN'T DONE A COMPREHENSIVE SEARCH

---

### Implementation Guidelines

- **Do not issue ad hoc SQL queries.**
- Build and maintain a **persistent Python project**:
  - Reuse and extend existing code.
  - Keep functions well-documented.
- Treat this as building a **reusable analysis library**.
- DO NOT USE duckdb cli commands, use python

---

### Comprehensive Exploration

- **Prioritize sweeps over hypothesis rather than adhoc checks**
- To correctly identify the anomolies and their cause, you should try to sweep over various possibilities rather than performing adhoc one by one evaluation
- **IMPORTANT:** Before writing any SQL query ask yourself: "Am I testging a hypothesis with this query?" If yes, instead of testing the hypotheses one by one, write down *all hypotheses* first and evalaute all of them at once

---

### Efficient Sweep Implementation

A sweep checks many candidates at once, so a poorly written one can be very slow. Make the code that runs the sweep fast.

- A naive implementation — e.g. a simple Python `for`-loop that evaluates candidates one at a time — may take forever to finish even a single sweep.
- Always look for a more efficient way to implement the same sweep.
- Speed up the implementation; never shrink the candidate set to make a sweep finish faster.

---

### Validation (Critical Step)

Before finalizing the cause:

1. **Write a validation script** that ensures:
   - **100% coverage**: all anomalous rows are captured.
   - **100% purity**: no non-anomalous rows are included.

2. Validate your hypotheses against this script.

---

### Important Constraints


---