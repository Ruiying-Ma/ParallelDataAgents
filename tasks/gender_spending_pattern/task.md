# Task: Do Male and Female Customers Spend Differently?

Identify the different shopping patterns of male and female customers in the `db.duckdb` database in this directory.

---

## Objective

Find a combination of shopping-related attributes that, when used to group all transactions, reveals a **clear and consistent** difference in how male (M) and female (F) customers distribute their spending across the groups. "Spending" means `net_paid` pooled across **all sales channels** — store, catalog, and web — not any single channel in isolation.

- For each gender, compute the fraction of total `net_paid` in each group (one distribution per gender), then the two metrics defined in `metrics_template.sql`: `max_diff` and `TV` (Total Variation distance). The objective is a grouping with **`TV > 95` and `max_diff > 45`** (percentage points), so that **two distributions differ substantially and consistently across all groups** — not just in one anomalous group.
- For each non-binary attribute, bin it into a binary attribute for group-by; the binning must be **semantically meaningful** and data-derived — bin each attribute from its actual value distribution in the data.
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

- **SQL File**: `shopping_attributes.sql`
    - A SQL file that, for each gender, computes the `net_paid` distribution across the discovered groups and reduces it to a **summary table** of two scalars: `max_diff` (largest per-group `|F_pct − M_pct|`) and `TV` (Total Variation distance = `0.5 × Σ|F_pct − M_pct|`).
    - **Build it from `metrics_template.sql`** (in this directory). **Pass thresholds: `max_diff > 45` and `TV > 95`.**

---

### duckloop

`duckloop` is a wrapper around duckdb built for large hypothesis sweeps. It helps you perform efficient hypothesis testing and looping over data.

DO NOT WRITE PYTHON LOOPS TO SWEEP CANDIDATE ATTRIBUTES. USE duckloop.

**Always use duckloop `top_k`.** If you only want the top candidate attributes from a sweep, NEVER sweep all and then filter in Python — set `order_by` and a small `top_k` in duckloop so it returns just the best candidates (e.g. `order_by=["TV DESC", "max_diff DESC"]` with `top_k=5`). Keep `top_k` **small**; a large `top_k` defeats the purpose. Do NOT skip `top_k` out of fear that sampling makes it unreliable. Even though duckloop **samples** under the hood to go fast, its `top_k` is **accurate**. **USE IT** — always push the ranking and cutoff into duckloop rather than pulling everything back and ranking in Python.

**Example — sweeping over attribute *pairs*** (each at its candidate binnings): each candidate is an `(attr_name, binning_sql)` pair, the loop variable carries the binning SQL, and `where` uses a name lookup to drop same-attribute pairs.

```python
attr_binnings = [
    ("<attribute 1>", "<attribute 1, binning a, binned to 0/1>"),   # the SAME attribute can appear
    ("<attribute 1>", "<attribute 1, binning b, binned to 0/1>"),   # multiple times under different binnings
    ("<attribute 2>", "<attribute 2 binned to 0/1>"),
    # ... be EXHAUSTIVE: every (attribute, candidate binning) pair you can think of
]
attr_of_binning = {binning: attr for attr, binning in attr_binnings}   # binning SQL -> attribute name
binnings        = [binning for _, binning in attr_binnings]            # the values actually swept
df = con.loop(
    "...",                 # the max_diff / TV metric (metrics_template.sql), grouping by {binning_a}, {binning_b}
    prefix="all_sales",    # CTE or existing table name
    binning_a=binnings, binning_b=binnings,
    where=lambda binning_a, binning_b: attr_of_binning[binning_a] < attr_of_binning[binning_b],   # distinct attributes + upper triangle
    order_by=["TV DESC", "max_diff DESC"],
    top_k=5,
)
# To sweep a SINGLE attribute, pass just binning_a so the metric groups by one attribute.
```

**Example — sweeping over *binning*** (attributes fixed, so no `where`): each loop variable is one attribute's list of binning strategies, and the sweep is their cartesian product.

```python
attr_a_binnings = [
    "<attribute A binned by strategy 1>",   # e.g. median split
    "<attribute A binned by strategy 2>",   # e.g. fixed threshold
]
attr_b_binnings = [
    "<attribute B binned by strategy 1>",   # e.g. median split
    "<attribute B binned by strategy 2>",   # e.g. top-quartile split
]
df = con.loop(
    "...",                                 # same max_diff / TV metric, grouping by {binning_a}, {binning_b}
    prefix="all_sales",
    binning_a=attr_a_binnings,             # sweep attribute A's binning strategies ...
    binning_b=attr_b_binnings,             # ... × attribute B's binning strategies
    order_by=["TV DESC", "max_diff DESC"],
    top_k=5,
)
```
---

### Methodology

Suggested workflow:
1. Setup db connection (use duckloop)
2. Potentially in a loop:
    1. Formulate hypotheses for candidate attributes 
    2. Sweep candidates using duckloop
    3. Reevaluate the candidate set:
        - If no distribution difference found (e.g., `TV < 95` for all candidates), it is possible you have not considered all semantically meaningful attributes and binning strategies---try more using duckloop.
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

## Comprehensive Exploration and Use of `duckloop`

- **Prioritize sweeps over hypothesis rather than ad hoc one-by-one checks**
- `duckloop` provides a library to easily enable sweeps — use it.
- **IMPORTANT:** Before writing any SQL query ask yourself: "Am I testing a hypothesis with this query?" If yes, instead of testing the hypotheses one by one, write down *all* candidates first and use `duckloop` to evaluate all of them at once.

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
