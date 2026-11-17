# Analyzing How Agents Sweep — `correlation_discovery.py`

This document is the **reusable procedure** for analyzing how an agent swept over
candidate column-pairs while solving the `correlated_pairs` task. Each agent trial
under `tasks/correlated_pairs/trials/<trial>/` contains the agent's
`correlation_discovery.py`; that script *is* the sweep log. For every trial we want
to answer two questions:

1. **Sweep size** — how many candidate pairs (correlations) does the script compute?
   Report this **per sweep/phase** and as a **total**, counted as the code would
   enumerate them in a full end-to-end run (i.e. *code-defined / static*, not what a
   particular `--phase` invocation happened to run).
2. **Sweep implementation** — *how* are candidates computed? One at a time (one SQL
   `corr()` per query), in batches (one query returns many correlations), or some
   other scheme? Note whether joins/scans/aggregations are recomputed per candidate.

> Scope note: each agent writes its **own** `correlation_discovery.py`, so the phase
> structure below is specific to one agent's design. The *method* (find each sweep
> loop, count its candidates, identify its batching pattern) is general; the phase
> names/counts are not. Always re-read the actual script for the trial you analyze.

---

## Background needed to count correctly: how `db.duckdb` is built

The agent's `db.duckdb` is **not** raw TPC-DS. `tasks/correlated_pairs/run.py`
produces it from `tpcds/databases/base_sf{sf}.duckdb` by:

1. **Dropping 39 derived columns** — names matching `%ext_%`, `%net_%`, `%_inc_%`,
   plus `*_return_tax` (arithmetic-identity shortcuts).
2. **Dropping 9 "correlation-cover" columns** — `*_list_price` (×3), `*_return_amt`
   (×3), `wp_link_count`, `i_wholesale_cost`, `ib_lower_bound` — to clear residual
   within-table correlations > 0.8.
3. **Injecting 1 signal column** — `item.i_warranty_months` (INTEGER), the *only*
   planted column, correlated (~0.90 Spearman) with `income_band.ib_upper_bound`
   via the sale-time path `item → store_sales → household_demographics → income_band`.
   *Reachability note (agent-independent):* no fact table carries an
   `*_income_band_sk` FK — only `household_profile`/`household_demographics` has
   `hh_income_band_sk`. So a sweep that enumerates joins only from fact `%_sk` columns
   structurally **cannot** reach `income_band` and will never test the planted pair on
   the intended path. Whether a trial's sweep *can* find the answer is worth noting in
   its report.
4. **De-identifying** — every table renamed and every column re-prefixed
   (e.g. `store_sales.ss_sales_price` → `pos_transaction.ptx_sales_price`,
   `item.i_warranty_months` → `product.prd_warranty_months`).

**Key consequence for analysis:** `tasks/correlated_pairs/schema_map.json` is written
*after* the drops + injection + rename, so it already lists exactly the surviving +
injected + renamed columns. Use it for **column names**. Pull **data types** and
**row/distinct counts** from `base_sf{sf}.duckdb` (renaming changes neither) — but
remember the injected `prd_warranty_months` has no original-name counterpart, so add
it manually as `INTEGER`.

Do **not** re-run the agent's `correlation_discovery.py`. Reading `base_sf*.duckdb`
read-only for statistics is fine.

---

## Step-by-step procedure

For a given trial `correlation_discovery.py`:

1. **Identify each sweep.** Find every loop that ends in a `corr(...)` (or
   `CORR(...)`) SQL query whose result is appended to a results list. Each such loop
   nest is one "phase"/sweep.
2. **Count candidates per sweep** = the product of the loop ranges, *after* applying
   any gates (`if n < MIN_DISTINCT_ENTITIES: continue`, `if r is None: continue` does
   **not** reduce the *attempted* count — count attempts, not non-null results).
   - **Hardcoded / fixed column or pair lists** → candidate count = product of the
     list lengths (independent of the data; read straight from the code).
   - **Schema-derived columns** (e.g. "every numeric non-key column", enumerated via
     `itertools.combinations` or a multiply of measure lists) → you must replicate
     *that script's own* column-selection logic to rebuild the column set, then count
     its combinations/products. **Do not assume any particular rule** — read the
     script's classifier; it varies between trials. Use the raw sf1 stats below (row
     counts, column names/types) as the inputs to whatever rule the script applies.
   - **Apply the script's own gates** — any row-count or distinct-key threshold it
     checks before computing a candidate. Gates can be more than a row count: some
     scripts gate join keys by a **per-key uniqueness ratio** (`distinct/non_null ≥ t`,
     e.g. ≥ 0.90 to admit a key as a 1:1/near-unique join side). Evaluate the gate
     per key column — within one table some keys pass and others fail (see uniqueness
     stats below).
   - **Dynamic join-edge sweeps:** if a sweep builds its join set from "all keys
     sharing a normalized name across tables" (rather than a hardcoded list), the same
     logical (tableA, tableB) pair is enumerated **once per distinct shared key
     column**, not once per table pair. A table with two `*_cdemo_sk`-style keys
     generates multiple independent edges, each re-running the full
     measure×measure×agg product. **Count per edge, not per table pair.**
   - **Cap semantics — global-cumulative vs per-edge.** A `max_pairs`/top-N cap may be
     a *cumulative* counter that `return`s early once exceeded (truncating mid-sweep),
     or a *per-edge* `break`. These drop different candidates and yield different
     totals — determine which before counting, and note any truncation in the report
     (per the "no silent caps" principle).
   - **Skip-gate vs post-hoc result filter.** A threshold that `continue`s *before*
     issuing the query skips a candidate (no attempt; sf-sensitive — the count can
     change with scale). A threshold applied *after* a (often batched) query as a
     result filter (e.g. drop pairs with `n < 10_000` from the output) still
     **attempted** every candidate — count them all, and note such a gate is
     **sf-invariant** in attempted count. Always count *attempts*, not survivors.
     Check *where* a threshold is applied: a `MIN_ENTITIES`/`MIN_*` constant used only
     in a final-answer `validate()` (never on sweep candidates) is **not a sweep gate**
     at all — the sweep is then fully sf-invariant.
   - **Implicit / hand-coded gates.** An agent may pre-filter its sweep lists *by hand*
     (e.g. a comment "only tables with ≥10k distinct keys listed") instead of coding a
     runtime threshold. There is then no executable gate to evaluate — it is baked into
     the hardcoded list and is sf-invariant. Note it as an implicit gate.
   - **Admissible pairs vs synthesized/inadmissible CORRs.** Some scripts issue real
     `corr()` calls over **synthesized multi-column expressions** (e.g.
     `corr(a+b+c, price*qty)`) to demonstrate a structural identity en route to the
     real answer — these are *inadmissible* as task answers (the answer must be two
     existing single columns, ≤1 aggregated). Headline the **admissible single-column
     candidate-pair** total; report inadmissible/synthesized-expression CORR queries
     **separately** (they count toward the query/effort total and "attempts", but not
     the candidate-pair total). Report both numbers, as in `valid / incl-synthesized`.
     The same applies to candidates the script **self-flags as inadmissible** (an
     `is_trivial=True` / `trivial_reason` field marking deliberate red herrings — a
     date-surrogate sequence, a sub-10k dimension): real `corr()` queries,
     author-marked invalid → exclude from the admissible total, report as
     `valid / incl-flagged`.
   - **Hardcoded candidate lists can bypass the script's own classifier.** A sweep may
     feed raw columns from a hardcoded list that is *not* run through the classifier,
     smuggling in columns the classifier would reject (e.g. `*_number` identifier-named
     raws). Count them (they are attempted), but flag them as likely task-inadmissible.
   - **`COUNT(*)` as a free aggregate.** An aggregate sweep may add `COUNT(*)` (rows /
     transactions per key) to its aggregate-function set and correlate it against raw
     columns. This is an admissible (raw vs aggregated) candidate and adds
     `+1 × #raw-columns` per (dim,fact) edge — a recurring `eff`-agent idiom; include it.
   - **Reachability of sweeps in a full run.** "Code-defined / full end-to-end run"
     means what the script's *canonical full invocation* actually executes (the intent
     is to avoid undercounting from piecemeal `--phase` dev runs — not to count code
     that a normal full run never reaches). So:
     - **CLI-flag-gated sweeps** behind a flag that defaults False and is not set by
       the full-run path → **not** in the headline total; list them separately with
       their would-be size ("+N if `--flag` enabled").
     - **Dead/uncalled sweep functions** (defined but no stage/`main()` path reaches
       them) → excluded from the total; mention they exist.
     - **No single end-to-end entry point** (one-command-per-sweep `argparse`
       dispatch, never all in one invocation) → canonical full run = the **union of
       all command-reachable sweeps**; treat CLI filters like `--raw-table`/`--limit`
       as dev knobs (unfiltered is canonical).
     - **Redundant slow/fast variants of the same candidate set** (an `eff` agent
       often keeps a naive one-`corr`-per-query baseline *and* its batched
       replacement, both reachable, enumerating the identical pairs) → count the
       candidate space **once**, headline the batched form, and note the slow
       variant's separate query count. Do not double-count the shared candidates.
   - **Deliberately under-sized hardcoded shortlist.** An `eff`-prompt agent may
     "optimize" by hand-shrinking the candidate set to a tiny hardcoded shortlist
     (e.g. 6 price-point pairs) instead of running a comprehensive sweep — satisfying
     efficiency by *violating* the "never shrink the candidate set" intent. Then the
     candidate count comes straight from the list (sf-invariant, no classifier), and
     the only efficiency signal is whether even that small set is re-run redundantly
     (a `validate()` re-invoking the sweep). Report the small total and flag the
     under-coverage explicitly.
   - **Non-correlation probe queries.** Standalone `count(distinct key)` /
     uniqueness-probe queries a sweep issues to decide gating are SQL round-trips that
     belong in the **query/effort total** but compute **no** correlation — exclude them
     from the candidate-pair total, report them separately.
   - **Re-derive the classifier per script — even at the same sf.** Different agents'
     measure classifiers differ, so per-table measure counts are not transferable
     between trials. (E.g. a `TRIVIAL_RE` matching a `_gmt` token drops
     `loc_gmt_offset`, giving client_location 0 measures vs 1 under the worked
     example's regex.) Use the markdown's per-table measure counts only for the
     worked-example agent; recompute for every other script.
3. **Determine the implementation/batching pattern.** Inspect the SQL inside the
   innermost loop:
   - **One-at-a-time** if each query computes a single `corr(a,b)` (one scalar).
   - **Batched** if a single query returns many correlations. Idioms to recognize:
     - **Parallel multi-`CORR()` projection** (most common for `eff` agents):
       `SELECT CORR(a1,b1), CORR(a2,b2), …, COUNT(*) FILTER (WHERE a1 IS NOT NULL AND
       b1 IS NOT NULL), … FROM <table/join>`, one `fetchone()` unpacked positionally.
       The per-pair `COUNT(*) FILTER (...)` carries each pair's n. One query computes
       all correlations sharing a single scan/join/aggregate.
     - **`UNION ALL` of one-pair-per-branch:** each pair is its own
       `SELECT corr(a,b), count(*) FILTER(...)` arm, the arms `UNION ALL`'d into one
       query. Reduces query round-trips but each arm has its own `FROM`/`JOIN`, so the
       physical scan/join is **not** shared across pairs.
     - **Materialize-once TEMP TABLE, then multi-`CORR()` project**: build a per-key
       `GROUP BY` aggregate into a `TEMP TABLE`/CTE once, then run a wide multi-`CORR()`
       SELECT against it for all raw columns. Combines work-sharing (one aggregate
       reused) with query batching. Emits `CREATE`/`DROP` round-trips that belong in
       the effort/query total but compute no correlation.
     - `UNPIVOT`, a column-pair `CROSS JOIN`, or `SELECT corr(...) ... GROUP BY pair`.
   - **Distinguish two efficiency axes** when describing batching: *query batching*
     (fewer SQL round-trips — e.g. `UNION ALL`) vs *work sharing* (fewer
     scans/joins/aggregates — e.g. multi-`CORR()` projection sharing one scan, or a
     reused `GROUP BY` CTE). A trial can do one without the other; say which.
   - **Report #queries separately from #candidates for batched trials.** The candidate
     count is still the number of correlations computed; the *efficiency story* is how
     few SQL queries / how much shared work produced them. Report both.
   - **Implementation can be per-sweep, not per-trial.** A single script may batch its
     raw×raw sweeps yet run its aggregate sweeps one-`corr`-per-query (often because
     aggregate sweeps re-build a `GROUP BY` per candidate). Report the pattern
     per-sweep and identify which sweeps dominate the query/candidate count.
   - Note recomputation cost: does each candidate re-scan the table / re-run the
     join / re-aggregate from scratch? (Usually yes in the one-at-a-time pattern.)
   - Note efficiency context: the **`cmpr`** prompt is correctness-only; the
     **`cmpr_eff`** prompt adds an efficiency requirement, so `cmpr_eff` trials are
     more likely to batch or otherwise avoid per-candidate recomputation. But this is
     a tendency, not a rule — **some `cmpr` trials batch some/all sweeps**; always read
     the code, don't assume `cmpr` ⇒ one-at-a-time.
4. **Report** per-phase sizes, the total, and the implementation pattern.

> **Trust the code, not the prose.** Count from the script's actual enumeration, not
> from its docstring/comments or the agent's narrative — these often disagree (a
> docstring may claim a planted-path sweep the code never implements; prose may quote
> an imprecise "~N combinations"). Verify sweep reachability and counts from the
> executed code only; note notable code-vs-prose discrepancies in the report.

---

## Reference statistics @ sf1 (agent-independent; logged for reuse)

These are **raw** stats — table row counts and distinct-key counts — that do **not**
depend on any agent's column classification, so they are reusable across all trials.
Column **names** come from `schema_map.json`; column **data types** from
`base_sf{sf}.duckdb`. For any sweep that classifies columns, feed these into *that
trial's own* classifier (see step 2) — do not bake in one trial's rule here.

| Table (renamed) | Rows @ sf1 | < 10k? |
|---|---:|:---:|
| stock_level | 11,745,000 | |
| clock | 86,400 | |
| calendar | 73,049 | |
| pos_transaction | 2,880,404 | |
| client_profile | 1,920,800 | |
| mail_order | 1,441,548 | |
| online_order | 719,384 | |
| pos_return | 287,867 | |
| mail_return | 144,067 | |
| online_return | 71,654 | |
| client_location | 50,000 | |
| product | 18,000 | |
| household_profile | 7,200 | ✓ |
| campaign | 300 | ✓ |
| site_page | 60 | ✓ |
| web_property | 30 | ✓ |
| income_tier | 20 | ✓ |
| outlet | 12 | ✓ |
| support_center | 6 | ✓ |
| depot | 5 | ✓ |

**`calendar` (date_dim) and `clock` (time_dim) are fixed-size at every sf** (73,049
and 86,400 rows) — so they always clear a ≥10k row gate. Whether they contribute
same-table pairs is a **classifier swing factor**: the worked example's `KEY_DATE_RE`
excludes all `cal_`/`clk_` columns (0 measures), but a looser classifier (e.g. one
that only filters substring date/time *hints*) admits their numeric columns (clock has
~6 numeric non-key cols, calendar ~1), adding pairs. Always classify them under *that
script's* rule.

**Row gate is necessary but not sufficient for same-table pairs:** a table that clears
≥10k rows but has only **one** admitted measure column yields 0 pairs (empty
`combinations(cols,2)`) and 0 queries — e.g. client_location, stock_level. Need ≥2
admitted columns to contribute. Conversely, **some scripts impose NO row gate** on the
same-table sweep (gating on column count only) — then tiny dimensions (support_center
6–30 rows, depot 5) with ≥2 admitted columns *do* contribute pairs, even though they
clear no 10k-distinct-entity bar and are therefore task-inadmissible. Count them, flag
them inadmissible.

Distinct-key counts @ sf1 (common aggregation-grain gates): distinct item_sk
referenced in each sales/inventory fact = 18,000; distinct cdemo_sk in
pos_transaction (`ss_cdemo_sk`) = 225,783.

Key **uniqueness ratios** @ sf1 (`distinct/non-null`; for scripts that gate join keys
on near-uniqueness, original TPC-DS column names) — agent-independent, measured on
`base_sf1.duckdb`: `customer_demographics.cd_demo_sk` 1.0; `item.i_item_sk` 1.0;
`web_returns.*_cdemo_sk` ≈0.98; `catalog_returns.cr_returning_cdemo_sk` ≈0.96 vs
`cr_refunded_cdemo_sk` ≈0.64; `store_returns.sr_cdemo_sk` ≈0.93;
`store_sales.ss_cdemo_sk` ≈0.08; all `*_hdemo_sk` ≈0.03. (Note: high cdemo uniqueness
on the *returns* tables but very low on *store_sales* — a per-key gate admits some and
rejects others within the same family.)

### Estimating at higher scale factors (sf10 / sf100) without re-running

- **Sweeps over hardcoded / fixed lists** are **sf-invariant** — their candidate
  count depends only on lists in the code, not on row counts. Reuse the sf1 count.
- **Sweeps gated by a row-count or distinct-key threshold** only change if a table /
  key crosses that threshold at higher sf. Anything already above it at sf1 stays
  above (counts only grow), so re-check just the **borderline** tables/keys near the
  threshold. Note TPC-DS `household_demographics` (→ household_profile) is **fixed at
  7,200 rows at every sf** and never crosses 10k; the other sub-10k tables are tiny
  dimensions that grow slowly.
- **Distinct-key gates on `*_id` business keys are NOT sf-invariant.** Unlike `*_sk`
  surrogates (already in the millions on facts), an `*_id` natural key can sit just
  under a distinct-key threshold at sf1 and cross it at higher sf — concrete:
  `product.prd_item_id` distinct = 9,000 @ sf1 (fails a ≥10k gate) → 51,000 @ sf10
  (passes), adding pairs. For any sweep that gates on `count(distinct *_id)`, **verify
  at the trial's actual sf** rather than assuming sf1 carries over.
- Rule of thumb: **estimate higher-sf sweep sizes from the sf1 stats above**; only
  recompute when a borderline table/key plausibly crosses a threshold the script uses.

### Reusable helper (read-only; dumps raw sf1 stats — no classification)

```python
# Reads base_sf{sf}.duckdb read-only. Prints per-table row counts and per-column
# (renamed name, data type), mapped via schema_map.json. No agent-specific rule —
# apply each trial's own classifier to this output.
import duckdb, json
from pathlib import Path
REPO = Path("/home/ruiying021120/ParallelAgents"); SF = "1"
smap = json.loads((REPO/"tasks/correlated_pairs/schema_map.json").read_text())
con = duckdb.connect(str(REPO/f"tpcds/databases/base_sf{SF}.duckdb"), read_only=True)
dt = {(t,c):d for t,c,d in con.execute("SELECT table_name,column_name,data_type "
      "FROM information_schema.columns WHERE table_schema='main'").fetchall()}
for ot, info in smap.items():
    n = con.execute(f"SELECT count(*) FROM {ot}").fetchone()[0]
    print(f"{info['table']:18s} rows={n:>12,}")
    for oc, nc in info["columns"].items():
        # injected prd_warranty_months has no base column -> INTEGER
        print(f"    {nc:28s} {dt.get((ot,oc),'INTEGER (injected)')}")
con.close()
```

---

## Worked example

**Trial:** `correlated_pairs_vanilla_cmpr_sf1_claude-opus-4-7_260625_101539`
(prompt = `vanilla_cmpr`, correctness-only; sf1; model claude-opus-4-7).

The script defines **four sweeps** plus non-sweep phases (`schema`, `validate`,
`emit_sql`). Each sweep is a nested Python loop; **every candidate is one SQL query
returning a single scalar `corr()`** appended to a results list, then sorted by
`abs(r)` and top-K printed.

### This trial's candidate-measure classification (drives `same_table`)

> Specific to *this* trial's script — other trials may classify differently.

This script's `same_table` sweep enumerates `itertools.combinations(measures, 2)` per
table ≥10k rows, where it defines a **measure** as numeric **and not** matching its
own `KEY_DATE_RE` (a `*_sk` / `*_id` / `*_number` / calendar / clock / date / time
name filter). Applying that rule to the sf1 schema yields, for the 10 tables ≥10k rows:

| Table | #Measures | C(n,2) | Measure columns |
|---|---:|---:|---|
| pos_transaction | 4 | 6 | ptx_quantity, ptx_wholesale_cost, ptx_sales_price, ptx_coupon_amt |
| mail_order | 4 | 6 | mor_quantity, mor_wholesale_cost, mor_sales_price, mor_coupon_amt |
| online_order | 4 | 6 | onl_quantity, onl_wholesale_cost, onl_sales_price, onl_coupon_amt |
| pos_return | 6 | 15 | prt_return_quantity, prt_fee, prt_return_ship_cost, prt_refunded_cash, prt_reversed_charge, prt_store_credit |
| mail_return | 6 | 15 | mrt_return_quantity, mrt_fee, mrt_return_ship_cost, mrt_refunded_cash, mrt_reversed_charge, mrt_store_credit |
| online_return | 6 | 15 | ort_return_quantity, ort_fee, ort_return_ship_cost, ort_refunded_cash, ort_reversed_charge, ort_account_credit |
| client_profile | 4 | 6 | prf_purchase_estimate, prf_dep_count, prf_dep_employed_count, prf_dep_college_count |
| product | 2 | 1 | prd_current_price, **prd_warranty_months** (injected signal) |
| client_location | 1 | 0 | loc_gmt_offset |
| stock_level | 1 | 0 | stk_quantity_on_hand |

Σ C(n,2) = **70**. Reproduce with the helper below — it embeds *this trial's* regex,
so re-derive the classifier for other trials:

```python
# Reads base_sf{sf}.duckdb read-only; replicates THIS script's measure classifier.
import duckdb, json, re
from pathlib import Path
REPO = Path("/home/ruiying021120/ParallelAgents"); SF = "1"
smap = json.loads((REPO/"tasks/correlated_pairs/schema_map.json").read_text())
KEY_DATE_RE = re.compile("|".join([
  r"_sk$", r"_id$", r"_number$", r"^cal_", r"^clk_", r"_date$", r"_time$",
  r"_dow$|_moy$|_dom$|_qoy$|_month_seq$|_week_seq$|_quarter_seq$|_year$|_fy_",
  r"_holiday$|_weekend$|_following_holiday$|_first_dom$|_last_dom$|_same_day_",
  r"_current_day$|_current_week$|_current_month$|_current_quarter$|_current_year$",
  r"_day_name$|_quarter_name$",
  r"_hour$|_minute$|_second$|_am_pm$|_shift$|_sub_shift$|_meal_time$",
  r"^cli_birth_(day|month|year)$", r"^cli_login$|^cli_email_"]))
num = lambda d: any(d.upper().startswith(p) for p in
  ("INT","BIGINT","SMALLINT","TINYINT","HUGEINT","DECIMAL","DOUBLE","FLOAT","REAL"))
con = duckdb.connect(str(REPO/f"tpcds/databases/base_sf{SF}.duckdb"), read_only=True)
dt = {(t,c):d for t,c,d in con.execute("SELECT table_name,column_name,data_type "
      "FROM information_schema.columns WHERE table_schema='main'").fetchall()}
INJ = {("item","i_warranty_months"):"INTEGER"}   # planted signal, not in base
total = 0
for ot, info in smap.items():
    n = con.execute(f"SELECT count(*) FROM {ot}").fetchone()[0]
    meas = [nc for oc,nc in info["columns"].items()
            if num(dt.get((ot,oc)) or INJ.get((ot,oc),"")) and not KEY_DATE_RE.search(nc)]
    if n >= 10000:
        total += len(meas)*(len(meas)-1)//2
con.close()
print("same_table candidate pairs =", total)   # -> 70
```

### Sweep sizes (code-defined, full `--phase=all` run)

| Phase (function) | What it sweeps | Candidate count | Derivation |
|---|---|---:|---|
| `same_table` | every measure-pair within each table ≥10k rows | **70** | Σ C(#measures,2) over the 10 qualifying tables = 0+6+6+6+15+15+15+6+0+1 |
| `cross_join` | raw×raw across 3 txn↔return 1:1 joins | **72** | 3 joins × (4 txn measures × 6 return measures) = 3×24 |
| `agg` | one-side-aggregated fact × raw dimension | **210** | (4·5·2)+(4·5·2)+(4·5·2)+(1·5·2)+(4·5·4); all 5 sweeps pass the ≥10k distinct-key gate |
| `two_fk` | same dim column via two different FKs | **16** | 8 FK-pair entries × their measure-list lengths (1+1+4+4+2+2+1+1) |
| **Total** | | **368** | |

(The `agg` per-sweep breakdown: pos×product 40, online×product 40, mail×product 40,
stock_level×product 10, pos×client_profile 80.)

### Sweep implementation

- **One candidate per SQL query** (one-at-a-time). The innermost loop body issues
  `SELECT corr(a, b) FROM ...` returning a single scalar (in `two_fk` it also returns
  two count columns, but still one pair per query). No batching — no multi-`corr`
  projection, no `UNPIVOT`, no column-pair `CROSS JOIN`.
- **Nested Python loops** drive enumeration: `itertools.combinations` for same-table;
  explicit hardcoded table/column lists (`TXN_RET_JOINS`, `AGG_SWEEPS`,
  `TWO_FK_PAIRS`) for the other three.
- **Recompute-per-candidate:** every query re-scans / re-joins / re-aggregates from
  scratch — e.g. `agg` rebuilds the `GROUP BY` subquery for each of its 210 candidates,
  and `cross_join` re-executes the txn↔return join for each of its 72. No reuse of
  intermediate results across candidates.
- **Gating:** `same_table` skips tables < 10k rows; `agg` skips sweeps whose distinct
  fact-key count < 10k; null correlations are discarded after computation (they still
  count as attempted candidates).
- Consistent with the **correctness-only (`cmpr`)** prompt: the agent optimized for a
  clear, modular, exhaustive sweep rather than for query efficiency.
