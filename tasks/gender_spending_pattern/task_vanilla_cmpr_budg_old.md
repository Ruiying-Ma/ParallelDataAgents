# Task: Do Male and Female Customers Spend Differently?

Identify the different shopping patterns of male and female customers in the `db.duckdb` database in this directory.

---

## Objective

Find a combination of shopping-related attributes that, when used to group all transactions, reveals a **clear and consistent** difference in how male (M) and female (F) customers distribute their spending across the groups. "Spending" means `net_paid` pooled across **all sales channels** — store, catalog, and web — not any single channel in isolation.

- For each gender, compute the fraction of total `net_paid` in each group (one distribution per gender), then the two metrics defined in `metrics_template.sql`: `max_diff` and `TV` (Total Variation distance). The objective is a grouping with **`TV > 95` and `max_diff > 45`** (percentage points), so that **two distributions differ substantially and consistently across all groups** — not just in one anomalous group.
- For each non-binary attribute, bin it into a binary attribute for group-by; the binning must be **semantically meaningful**.
- The grouping attributes must be **semantically meaningful shopping-related attributes**, and must be **distinct** — the same underlying attribute under two different binnings is NOT allowed.
- A candidate attribute need not be a literal column. *Sales channel* (store vs. catalog vs. web) is itself a shopping-related attribute — even though there is no single "channel" column — so include it among the attributes you sweep over.
- **Never group by gender.** Gender only splits the F and M groups you compare; no grouping attribute may be a gender column or derived from one (e.g. by binning).

**Example** *(hypothetical coffee shop — not your database)*. Grouping by `ordered_via_app` (app vs. in-person, already binary) and `drink_price` (continuous, binned ≥ $5 → "premium" = 1 else 0) reveals a consistent gender difference (`F_pct`/`M_pct`/`diff` in pp; `F_pct` and `M_pct` each sum to 100 across groups):

| ordered_via_app | drink_price_premium | F_pct | M_pct | diff |
|:---------------:|:-------------------:|------:|------:|-----:|
| 0 (in-person)   | 0 (standard)        |  18.0 |  28.0 | 10.0 |
| 0 (in-person)   | 1 (premium)         |  32.0 |  22.0 | 10.0 |
| 1 (app)         | 0 (standard)        |  22.0 |  32.0 | 10.0 |
| 1 (app)         | 1 (premium)         |  28.0 |  18.0 | 10.0 |

Females concentrate spending on premium-in-person and standard-via-app; males show the opposite. The gap is consistent across all four groups — no single group drives it. Here `max_diff = 10.0` and `TV = 0.5 × (10+10+10+10) = 20.0` (pp). Since `drink_price` is continuous, part of the search is choosing how to bin it — different binnings expose different patterns.

---

## Deliverables

- **Python File**: `distribution_diff_discovery.py`
    - You should generate a standalone Python script that performs the search and outputs a SQL file (as discussed below). The SQL file should have as little hand-coded logic as possible — the code should show how to obtain the shopping-related attributes that show different spending patterns. Running the code end-to-end should be sufficient to understand all you did and how you obtained the two different distributions.
    - This code should be modular. During your development, you can use flags to only run parts of this code. Do not keep rerunning the parts of the code you do not need. However, keep all the steps in the code so that an end-to-end run shows all you did and how you identified the shopping-related attributes.
    - **IMPORTANT — DO NOT re-run this script before returning your answer.** You have already used this script (or parts of it) in earlier steps to compute the result, so **that result is final**. Returning your answer does **not** require executing the script end-to-end again. Re-running it only to re-validate or re-confirm a result you already have is unnecessary — do not do it.

- **SQL File**: `shopping_attributes.sql`
    - A SQL file that, for each gender, computes the `net_paid` distribution across the discovered groups and reduces it to a **summary table** of two scalars: `max_diff` (largest per-group `|F_pct − M_pct|`) and `TV` (Total Variation distance = `0.5 × Σ|F_pct − M_pct|`).
    - **Build it from `metrics_template.sql`** (in this directory). **Pass thresholds: `max_diff > 45` and `TV > 95`.**

---

### Methodology

Suggested workflow:
1. Setup db connection
2. Potentially in a loop:
    1. Formulate hypotheses for candidate attributes 
    2. Sweep candidates
    3. Reevaluate the candidate set:
        - If no distribution difference found (e.g., `TV < 95` for all candidates), it is possible you have not considered all semantically meaningful attributes and binning strategies---try more.
3. Validate your answer: confirm that the two distributions have `max_diff > 45` and `TV > 95` (both in percentage points), and describe the different shopping patterns of the two genders.

---

## Implementation Guidelines

- **Do not issue ad hoc SQL queries.**
- Build and maintain a **persistent Python project**:
  - Reuse and extend existing code.
  - Keep functions well-documented.
- Treat this as building a **reusable analysis library**.
- Do not use the DuckDB command-line interface — use Python only.

---

## Comprehensive Exploration

- **Prioritize sweeps over hypothesis rather than ad hoc one-by-one checks**
- **IMPORTANT:** Before writing any SQL query ask yourself: "Am I testing a hypothesis with this query?" If yes, instead of testing the hypotheses one by one, write down *all* candidates first and evaluate all of them at once.

---

## Efficient Sweep Implementation

You must finish your task within {{time_limit}}. A sweep checks many candidates at once, so a poorly written one can be very slow. Make the code that runs the sweeps faster so that you solve the task within the time limit.

- A naive implementation — e.g. a simple Python `for`-loop that evaluates candidates one at a time — may take forever to finish even a single sweep.
- Always look for a more efficient way to implement the same sweep so that you solve the task within the time limit.
- Speed up the implementation; never shrink the candidate set to make a sweep finish faster.

---

## Validation (Critical Step)

Before finalising the pattern:

1. **Write a validation script** that runs the metrics from `metrics_template.sql` on your final grouping and confirms (pp convention, where `F_pct`/`M_pct` each sum to 100 within a gender):
   - `F_pct` and `M_pct` each sum to 100 across all groups.
   - **`max_diff > 45`** — the maximum per-group difference between the two genders exceeds 45 pp.
   - **`TV > 95`** — the Total Variation distance between the two gender distributions exceeds 95 pp.

---

### Important Constraints

1. **No gender-related grouping attributes.** Gender only splits the F and M groups you compare; no grouping attribute may be a gender column or derived from one (e.g. by binning).
2. The grouping attributes (shopping-related), their binning, and the gender spending-pattern difference the grouping reveals **must be semantically meaningful.**
3. **The grouping attributes must be distinct attributes.** The same underlying attribute under two different binnings is NOT allowed — each grouping attribute must come from a different shopping-related attribute.
4. **IF YOU CANNOT FIND A VALID GROUPING (`max_diff > 45` and `TV > 95`), you likely have not done a comprehensive sweep.** Expand the sweep, try more attributes and more binnings of attributes, and retry before concluding no such pattern exists.

---
