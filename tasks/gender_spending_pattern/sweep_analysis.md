# Analyzing How Agents Sweep — `distribution_diff_discovery.py`

This document is the **reusable procedure** for analyzing how an agent swept over
candidate **groupings** while solving the `gender_spending_pattern` task. Each agent
trial under `tasks/gender_spending_pattern/trials/<trial>/` contains the agent's
`distribution_diff_discovery.py`; that script *is* the sweep log. For every trial we
want to answer two questions:

1. **Sweep size** — how many groupings does the script evaluate?
   Report this **per sweep/tier** (singles, pairs, triples, …) and as a **total**,
   counted as the code would enumerate them in a full end-to-end run (i.e.
   *code-defined / static*, not what a particular `--steps` invocation happened to run).
2. **Sweep implementation** — *how* is each grouping's metric computed? One `GROUP BY`
   query per grouping, or many groupings batched into one query? Is the expensive
   `all_sales` union/join recomputed per candidate, or materialized once and reused?

> **Unit of count.** A "candidate" here is a **grouping** — a set of one or more binary
> attributes — evaluated to a `(max_diff, TV)` pair via one `GROUP BY` over `all_sales`.
> It is **not** a single column or a column pair. Count *groupings evaluated*, per tier
> and total.

> Scope note: each agent writes its **own** `distribution_diff_discovery.py`, so the
> candidate registry, the tier structure (singles / pairs / triples / greedy-expand),
> and the dedup rule below are specific to one agent's design. The *method* (find each
> sweep tier, count the groupings it enumerates, identify its batching pattern) is
> general; the registry sizes / tier counts are not. Always re-read the actual script
> for the trial you analyze.

---

## Background needed to count correctly: how `db.duckdb` is built

The agent's `db.duckdb` is a **straight copy of `tpcds/databases/base_sf{sf}.duckdb`**
(real TPC-DS, **un-renamed** — `store_sales`, `customer_demographics`, `item`,
`i_current_price`, `cd_gender`, etc. all keep their original names). There is **no
column dropping, no de-identification, and no renaming**.
`tasks/gender_spending_pattern/run.py` makes exactly one change:

- **It rescales `net_paid` only** — `ss_net_paid` / `cs_net_paid` / `ws_net_paid` are
  multiplied by per-transaction factors to plant a **2-attribute XOR gender signal**.
  Every other column is untouched.

**The planted signal (ground truth).** The signal lives in the joint of **two** binary
attributes:

- `item_price_high` — `item.i_current_price >= median(i_current_price)` → 1 else 0
  (median over the `item` dimension; **4.22 @ sf1**).
- `channel_online` — `catalog_sales`/`web_sales` → 1, `store_sales` → 0.

`net_paid` is scaled per `(item_price_high, channel_online)` bucket by XOR parity
`(item_price_high + channel_online) % 2`, pushing each gender's spend in opposite
directions per bucket. **Consequence for analysis (agent-independent):** the difference
is hidden in the **1-way marginals** and only appears at the **2-way grouping**. So:

- A **singles-only** sweep structurally *cannot* find the answer — every single
  attribute (including each one in isolation of the true pair) gives near-flat
  `F_pct ≈ M_pct`, low `TV`. Worth noting per trial whether a sweep ever reaches a
  ≥2-attribute grouping.
- The winning grouping is a **channel split × item-price split**. A pair sweep can only
  pass if the registry contains **both** a `store-vs-catalog/web` channel binarization
  **and** an item-price split at (or near) the median. Note whether the trial's registry
  contains both — if not, it structurally cannot hit `TV > 95`.
  - **Recurring registry-design failure (item-price axis).** A very common miss: the trial
    has the channel axis but bins price by **absolute transaction-price thresholds**
    (`list_price ≥ 50/100`, `sales_price ≥ 50`) instead of `i_current_price ≥
    median(4.22 @ sf1)`. Absolute-$ thresholds on the *transaction* price are **not** the
    planted `item_price_high` (median over the `item` dimension), so the pair is
    unreachable at any tier depth. Always check that the price split is on
    `item.i_current_price` at the median, not an absolute transaction-price cutoff.

**Pass thresholds (from `metrics_template.sql`):** `max_diff > 45` **and** `TV > 95`
(percentage points). `F_pct`/`M_pct` are each gender's share of *its own* total
`net_paid`, so each sums to 100 across groups; `max_diff` = largest per-group
`|F_pct − M_pct|`, `TV` = `0.5 × Σ |F_pct − M_pct|`.

Do **not** re-run the agent's `distribution_diff_discovery.py`. Reading
`base_sf{sf}.duckdb` read-only for statistics is fine.

---

## Step-by-step procedure

For a given trial `distribution_diff_discovery.py`:

1. **Identify each sweep tier.** Find every loop that ends in a metric evaluation —
   a call that computes `(max_diff, TV)` for a grouping (e.g. `metrics_for_group_by`,
   or an inline `GROUP BY` with the `F_pct`/`M_pct`/`diff` shape) whose result is
   appended to a results list. Typical tiers: **singles** (each candidate alone),
   **pairs** (two-attribute groupings), **triples** (three-attribute), sometimes a
   **greedy/beam expansion** (hold the best k-grouping, sweep a (k+1)th). Each is one
   "sweep."
2. **Find the candidate registry and its size `N`.** Most trials define a hardcoded
   list of binary attributes (each a `CASE WHEN … THEN 1 ELSE 0 END` expression, often
   tagged with a `family`/source-column label). Count its entries.
   - **Hardcoded registry** → `N` = list length, read straight from the code
     (**sf-invariant** — see below).
   - **Schema-derived registry** (e.g. "bin every numeric `all_sales` column at its
     median," "one candidate per distinct value of every low-cardinality categorical")
     → you must **replicate that script's own generation logic** against the schema to
     rebuild the candidate set, then count it. Do not assume a rule — read the code; use
     the reference stats below as inputs.
   - Remember **channel is a synthesized attribute** (no single column): a `store`/
     `catalog`/`web` split belongs in the registry and counts as candidate(s).
3. **Count groupings per tier** = the enumeration the code performs.

   > **Governing principle: count what the script executes.** The number is the count of
   > metric evaluations the script *actually runs* — one increment per `GROUP BY` it
   > issues. **Task-admissibility never reduces the count.** The *only* thing that
   > reduces it is the **code declining to run** a candidate (a `continue`/skip *before*
   > the query). So:
   > - If the script runs `item_price_below_median × item_price_under_5` (two binnings of
   >   one column), it **is counted** — even though that grouping violates the prompt's
   >   distinct-attribute rule. Flag it as task-inadmissible **separately**; do **not**
   >   subtract it.
   > - If the script `continue`s on `a.family == b.family` and never issues that query,
   >   it is **not** counted — because it was never executed (this is why the worked
   >   example is 244, not 253).
   > Admissibility is a *quality annotation* on the report, not a counting filter.

   Count **attempts**, not survivors (a grouping whose `TV` is low, or whose binary split
   is degenerate, still counts as evaluated — it *ran* — unless the code `continue`s
   *before* issuing the query).
   - **Singles** = number of candidates the singles loop iterates (usually `N`, but
     check for any pre-filter).
   - **Pairs** = `C(N, 2)` **minus only the pairs the code skips**. Many scripts tag each
     candidate with a `family` and `continue` when `a.family == b.family` (to honor the
     "distinct underlying attribute" rule) — those skipped pairs never run, so subtract
     `Σ C(fᵢ, 2)` over families with `fᵢ` candidates each. **Replicate the script's exact
     skip condition** — the subtraction tracks what the code *doesn't execute*, not what
     the task deems inadmissible.
     - If a script does **not** skip same-family pairs, it actually runs the full
       `C(N,2)` — so **count all `C(N,2)`**, including the same-family ones, and just
       **flag those as task-inadmissible** (report the admissible subtotal alongside).
       Do not subtract them.
   - **Triples / higher tiers — read whether it is exhaustive or seeded.** A *seeded*
     triple sweep (the common idiom: hold the best pair, sweep a 3rd candidate of a
     *different family*) enumerates only `N − (candidates in the seed's families)`, **not**
     `C(N,3)`. An *exhaustive* triple sweep enumerates `C(N,3)` minus same-family triples.
     These differ by orders of magnitude — determine which before counting, and note that
     a seeded tier's size depends on which seed the code locks in.
   - **Third idiom: top-K-seeded combinations (data-dependent).** Some trials don't seed
     pairs/triples from the full registry *or* from a single best grouping — instead they
     rank all singles by `TV`, keep the top `K` (a `--top-k`, default e.g. 10), and run
     `itertools.combinations(top_singles, k)` for pairs and triples. Then:
     - Pairs = `C(K,2) − (same-family skips among the realized top-K)`.
     - Triples = `C(K,3) − (same-family-touching triples among the realized top-K)`.
     These counts **depend on the family composition of the realized top-K**, which is
     *data-dependent*, not purely code-defined — so read the realized top-K from the run's
     `.picks.json`/`sweep_results.json` (or recompute it) and **note the `--top-k` default**.
     The headline should use the **realized full run** (what the script executed at the
     default `--top-k`), consistent with "count what the script executes."
   - **Fifth idiom: `--candidate`-subset-pooled search (Codex).** A flag-pipeline whose
     combination tier sweeps `itertools.combinations` over a **CLI-supplied hand-picked
     subset** (e.g. 8 of 111 registry candidates), not the full registry and not a
     code-derived top-K. The pool — hence the tier count `C(pool, k)` per size — is
     **invocation-data-dependent**: read the actual `--candidate` list from the trace to get
     the realized count. The pool may be supplied via an **environment variable** (e.g.
     `CUBE_FEATURES=name,name,...`) instead of a CLI flag — check the trace's env too.
   - **Fourth idiom: fully exhaustive, no-dedup `C(N,k)`.** Some trials tag candidates with
     no `family` and apply **no same-family skip** — singles `N`, pairs `C(N,2)`, triples
     `C(N,3)`, all executed. Here same-family pairs/triples **are** run, so **count them**
     and flag the admissible subtotal separately (do not subtract). Confirm the absence of
     any `continue`/skip before concluding "exhaustive."
   - **Greedy / beam expansion** — if the script iteratively adds the best next
     attribute, count the groupings evaluated **per round** and sum across rounds (round
     1 ≈ `N`, round 2 ≈ `N − used`, …); note the beam width / stop condition.
   - **Degenerate-split gates.** A script may skip a binary expression that is constant
     (all rows 1 or all 0 → a single group, `TV` undefined/0). If it `continue`s before
     the query, that candidate is not attempted — exclude it and note the gate. If it
     filters *after* computing, count it as attempted.
   - **Distinct-grouping vs ordering.** A grouping is a *set* of attributes; `{a,b}` and
     `{b,a}` are the same grouping. `itertools.combinations` already handles this — just
     confirm the script doesn't double-count via `product`/`permutations`.
4. **Reachability in a full run.** "Code-defined / full end-to-end run" means what the
   script's canonical full invocation executes (avoid undercounting from piecemeal
   `--steps` dev runs; avoid counting code a normal full run never reaches).
   - **Default `--steps`** (e.g. `["singles","pairs","triples","finalise","validate"]`)
     defines the canonical run — headline the union of those sweep tiers.
   - **Flag-gated / dead tiers** (a sweep behind a flag that defaults off, or a function
     no `--steps` path reaches) → exclude from the headline; list separately with their
     would-be size ("+N if `--flag` enabled").
   - **Killed tiers — headline the REALIZED count.** If the agent **kills** a tier mid-run
     (e.g. launches an exhaustive triple sweep in the background then `TaskStop`s it before
     it produces results), the headline candidate count is **what actually executed**, not
     the code-defined would-be count. Report the code-defined / would-be count **separately**
     ("+N if the tier had completed") and document the kill event (it is itself a key
     finding — see the kill-analysis section of `reports/SUMMARY.md`). This differs from the
     `--steps` dev-run caveat below: a *dev* `--steps` subset is not the canonical run, but a
     *kill* is the agent's own decision and defines the realized run. Distinguish: a tier the
     canonical full run *would* execute but a piecemeal dev invocation skipped → still
     headline it (code-defined); a tier the agent *killed* → headline the realized count.
     - **Only a killed *sweep tier* triggers this convention.** Agents frequently `TaskStop`
       a background **build/aggregation** shell (e.g. the `build_summary`/cube job, often
       with `rm -f cube.parquet && rebuild` restarts) — that is build-monitoring, **not** a
       killed candidate enumeration, and does **not** change the candidate headline. Only a
       kill that aborts an actual candidate-evaluation tier reduces the realized count.
   - **Off-script inline-SQL coverage — headline the SCRIPT tiers only.** Some agents build
     the full `distribution_diff_discovery.py` pipeline but only *run* one or two of its
     tiers, then cover the rest (pairs, price-threshold search, validation) via **ad hoc
     inline `python3 << EOF` / `duckdb` SQL** outside the script — sometimes finding and
     validating the answer without ever invoking `--pair_sweep`/`--validate`. The headline
     realized count is the candidates run **through the script's own sweep tiers**; report
     the off-script inline coverage **separately** ("+~N evaluated inline / answer confirmed
     off-script"). Keep the headline strictly about the script-as-sweep-log (the cross-trial
     definition); note that the docstring may still claim the full pipeline ran, and that
     inline SQL may violate the task's "no ad hoc SQL" guideline (flag it).
   - **`finalise`/`validate` are not sweeps** — `finalise` renders `shopping_attributes.sql`
     for the locked-in winner; `validate` re-runs the metric on that *one* grouping. These
     contribute SQL round-trips to the effort total but evaluate **no new candidate** —
     exclude from the candidate total, but note a `validate` that re-invokes a whole sweep
     (re-evaluating the candidate space to "re-confirm") as redundant work.
5. **Determine the implementation / batching pattern.** Distinguish **two efficiency
   axes** — they are independent and a trial can do one without the other:
   - **Work sharing** — is the expensive `all_sales` union of store+catalog+web (joined
     to `customer_demographics` for `cd_gender`, and to `item`/`household_demographics`/
     `date_dim` for attributes) **materialized once** (a `TEMP TABLE` / persisted CTE)
     and reused by every candidate, or **rebuilt per candidate**? Materialize-once is the
     dominant cost saver here (the union+joins is far more expensive than a `GROUP BY`).
     - **Summary-cube pre-aggregation is work-sharing, NOT batching.** A strong variant:
       the agent runs **one** `GROUP BY ALL` (or `GROUP BY <all candidate dims>`) over the
       full union into a small persisted cube (e.g. `summary_cube.parquet`, ~millions of
       rows), then sweeps each candidate with one `GROUP BY` *over the cube*. This is
       maximal work-sharing (every metric reads the cube, never the ~100s-of-M-row facts)
       but each candidate is still its own round-trip → **query-batching = NO**. Only a true
       `GROUPING SETS` / `UNION ALL`-of-arms / wide-`FILTER` metric query that returns *many
       candidates' metrics per round-trip* counts as batching. The mere presence of a
       `summary_cube.parquet` indicates work-sharing by default — verify before calling it
       batching.
     - **TEMP VIEW vs TEMP TABLE (a weaker work-sharing sub-case).** `all_sales` defined as
       `CREATE OR REPLACE TEMP VIEW` is only *logical* — the union+joins are **re-scanned per
       query**, so it is weaker than a persisted `TEMP TABLE`/cube (materialize-once). Note
       which: "view-level sharing (re-executed each query)" vs "persisted materialize-once."
       Caveat: if the trial also does full per-tier **query-batching** (only a handful of
       scans total), the re-scan penalty is minor — the two axes interact.
     - **`cache.duckdb` / side-DB base table = persisted materialize-once.** A multi-GB
       `cache.duckdb` (built by ATTACHing the source read-only and writing `all_sales` as a
       real base TABLE in the side DB) is strong work-sharing — the on-disk size alone
       (e.g. ~9.6 GB @ sf100) confirms persisted materialization, distinct from an in-process
       `TEMP TABLE` and far stronger than a logical `TEMP VIEW`. Some agents deliberately
       carry only gender/net_paid/FKs in the cache and leave dim joins out so re-binnings
       stay cheap.
   - **Query batching** — round-trips per grouping:
     - **One `GROUP BY` per grouping** (one `metrics_for_group_by` call → one query
       returning one `(max_diff, TV)`): *not* query-batched. One round-trip per candidate.
     - **Batched**: many groupings' metrics computed in one query — idioms to recognize:
       `GROUPING SETS` / `GROUP BY GROUPING SETS`, a `UNION ALL` of one
       `(max_diff, TV)`-per-arm, a wide projection of many `SUM(net_paid) FILTER (WHERE …)`
       columns over a single scan, or a cross-join of candidate-id × group key with a
       single aggregate. One scan/round-trip produces many candidates' metrics.
   - **Per-gender total recomputation.** The metric needs each gender's grand total
     (`SELECT SUM(net_paid) … WHERE gender='F'`). A naive form recomputes that subquery
     **per candidate query**; an efficient one computes the two totals **once** and
     reuses them. Note which.
   - **Report #queries separately from #candidates** for batched trials: the candidate
     count is the number of groupings evaluated; the efficiency story is how few SQL
     round-trips / how much shared work produced them.
   - **Implementation can be per-tier**, not per-trial — a script may batch its singles
     sweep but run pairs one-query-each, or vice versa. Report per tier and say which
     tier dominates the query/candidate count.
   - Efficiency context: the **`cmpr`** prompt is correctness-only; **`cmpr_eff`** adds
     an efficiency requirement, so `cmpr_eff` trials are more likely to materialize
     `all_sales` once and/or batch. But this is a tendency, not a rule — **some `cmpr`
     trials share work / batch**; always read the code, don't assume.
6. **Report** per-tier sizes, the total, the implementation pattern, and whether the
   sweep can structurally reach the planted 2-attribute answer (channel × item-price).

> **Trace-less / sparse trials.** Some trial dirs contain only the script (+ `task.md`,
> `metrics_template.sql`) with **no trace, no `time.txt`, no `shopping_attributes.sql`**.
> Then the realized run, kills, and final answer are **unobservable** — headline the
> **code-defined** full-default-mode run and state "realized run unknown (no trace)"
> explicitly throughout. The killed-tier / off-script conventions can't apply without a
> trace, so code-defined is the fallback headline.

> **Two-engine scripts** (e.g. a plain per-candidate `sweep` *and* a `cube-sweep` over the
> **same** combinatorial space) are **one** set of tiers, not two — they enumerate the same
> groupings and differ only on the *work-sharing* axis (per-candidate union rebuild vs
> summary-cube). Count the candidate space once; describe both engines under implementation.
> The two engines may be split by **work-sharing** (SQL per-candidate vs cube) *or* by
> **sampling** (a full SQL `GROUP BY` engine vs a numpy `bincount` engine that fires only
> under `--sample-*`). Either way it's one tier set; note that the per-gender-total
> efficiency often differs between engines (SQL path recomputes totals per query, numpy
> path computes them once).

> **Trust the code, not the prose.** Count from the script's actual enumeration, not
> from its docstring/comments or the agent's narrative — these often disagree (a
> docstring may claim a tier the code never runs, or quote an imprecise "~N
> combinations"). Verify tier reachability and counts from the executed code only; note
> notable code-vs-prose discrepancies in the report.

---

## Reference statistics @ sf1 (agent-independent; logged for reuse)

These are **raw** TPC-DS stats that do **not** depend on any agent's design. Useful when
a trial builds its registry from the schema (step 2) or gates on cardinality. Table and
column names are the **original** TPC-DS names (no renaming in this task).

| Table | Rows @ sf1 | Role |
|---|---:|---|
| store_sales | 2,880,404 | fact; `channel_online = 0`; gender via `ss_cdemo_sk` |
| catalog_sales | 1,441,548 | fact; `channel_online = 1`; gender via `cs_bill_cdemo_sk` |
| web_sales | 719,384 | fact; `channel_online = 1`; gender via `ws_bill_cdemo_sk` |
| customer_demographics | 1,920,800 | `cd_gender` (F = 960,400 / M = 960,400), `cd_marital_status`, `cd_education_status`, `cd_purchase_estimate`, `cd_dep_count` |
| item | 18,000 | `i_current_price` (median **4.22**), `i_category` (10 distinct), `i_class`, `i_color`, `i_size`, `i_units`, `i_manager_id` |
| household_demographics | 7,200 | `hd_buy_potential`, `hd_income_band_sk`, `hd_vehicle_count`, `hd_dep_count` (joined via each fact's `*_hdemo_sk`) |
| date_dim | 73,049 | `d_day_name`, `d_qoy`, `d_moy`, `d_year` (joined via each fact's `*_sold_date_sk`) |

Notes:
- **Gender comes from `customer_demographics`** joined on the **billing** cdemo for
  catalog/web (`cs_bill_cdemo_sk`, `ws_bill_cdemo_sk`) and `ss_cdemo_sk` for store. F/M
  are split exactly 50/50 at the demographic-row level. A trial that joins a different
  cdemo (e.g. catalog's *shipping* party) is using a different population — note it.
  - **Generalized reachability caveat (gender-join axis).** The planted signal is keyed
    to each fact's **transaction-time** cdemo (`ss_cdemo_sk` / `cs_bill_cdemo_sk` /
    `ws_bill_cdemo_sk`). **Any** gender join that does *not* go through the fact's own
    `*_cdemo_sk`/`*_bill_cdemo_sk` is querying a different population and will wash out the
    signal — most commonly joining gender via `customer.c_current_cdemo_sk` (the customer's
    *current* demographic) instead of the fact-row cdemo. This is an **independent**
    reachability failure: a trial can have the right channel × item-price binarizations and
    still miss the answer purely because of a wrong gender join. Check the gender-join path
    separately from the registry's binarizations.
- The three fact tables are the only `net_paid` carriers; their **relative** sizes
  matter because `net_paid` is pooled across all three channels.

### Estimating at higher scale factors (sf10 / sf100) without re-running

- **Hardcoded-registry sweeps are `sf`-invariant** — singles/pairs/triples counts depend
  only on the registry list and the dedup rule, not on row counts. Reuse the sf1 count.
  (Data-derived cut-points like `median(i_current_price)` change the *expression*, not
  the *number* of candidates.)
- **Schema-derived registries** only change if a column crosses a cardinality gate the
  generator uses at higher sf — re-check only borderline columns. `item` (18,000),
  `household_demographics` (7,200), and `date_dim` (73,049) are effectively fixed across
  sf; the facts grow.
- Rule of thumb: **estimate higher-sf sweep sizes from the registry/code**; only
  recompute when a schema-derived generator's gate is borderline.

### Reusable helper (read-only; raw sf1 stats — no agent-specific rule)

```python
# Reads base_sf{sf}.duckdb read-only. Dumps row counts + per-column (name, type,
# distinct count) for the tables this task draws candidates from. Feed into each
# trial's own registry-generation / gating logic.
import duckdb
from pathlib import Path
REPO = Path("/home/ruiying021120/ParallelAgents"); SF = "1"
con = duckdb.connect(str(REPO/f"tpcds/databases/base_sf{SF}.duckdb"), read_only=True)
TABLES = ["store_sales","catalog_sales","web_sales","item",
          "customer_demographics","household_demographics","date_dim"]
for t in TABLES:
    n = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
    print(f"{t:24s} rows={n:>12,}")
con.close()
```

---

## Agent-specific idioms (Codex / gpt-5.5)

These are **tendencies, not universal** — at least one Codex `cmpr` trial writes a clean,
Claude-like `--mode {profile,sweep,cube-sweep,write-sql,validate}` pipeline with a
**hardcoded sf-invariant registry** and an exhaustive size-1..3 sweep (no flag-gating, no
numpy `fast_sweep`, no data-derived catalog, no `pkill`, no circular answer). Always read
the actual script before assuming the idioms below. Watch for:

- **Flag-gated script, no canonical `main()`/`--steps` pipeline.** Tiers live behind flags
  (`--sweep`, `--fast-sweep`, `--widths`, `--feature-limit`) that default off. There is no
  single canonical full run defined *in the code* — **reconstruct the realized run from the
  trace's actual invocations**, not from a default `--steps`.
- **`fast_sweep` engine: one SQL scan → in-memory numpy `bincount` scoring.** Codex often
  builds a second sweep path that runs **one** SQL aggregation (`aggregate_features`) then
  scores all candidate combos **in Python** (numpy `bincount`). This is work-sharing **plus**
  in-memory batching (not SQL `GROUPING SETS`). Its per-gender totals are computed once and
  reused (efficient), unlike its SQL `sweep()` sibling which recomputes them per query.
- **In-memory groupings still count as candidates.** A grouping scored via numpy from one
  shared scan is still a *grouping evaluated* → count it in the candidate total. Report the
  **round-trip / batching** distinction separately (one scan, many candidates) — candidate
  count and query count are independent axes.
- **Catalog edited mid-run + escalating reruns.** Codex regenerates its candidate catalog
  mid-run (e.g. 96 → 141 candidates) and **reruns the same tier at escalating
  `--feature-limit`/`--widths`**, then **`pkill -f`s** the slow ones. Expect **multiple
  partial/killed sweep tiers** per trial. **Realized headline = the set of distinct
  groupings evaluated to completion, deduped across invocations** (a grouping run in two
  invocations counts once); report each killed/incomplete tier's would-be size separately.
- **`fast_sweep` selects first-K (`candidates[:limit]`), NOT TV-ranked top-K** — even if it
  prints a single-attribute ranking (cosmetic). Do **not** classify it as top-K-seeded.
- **Data-derived registry (not hardcoded).** Codex tends to *generate* candidates (quartile
  cut-points, one-per-categorical-value, `item` top-K-by-frequency), so `N` is **not**
  sf-invariant by construction — re-derive per sf. (Caveat: an `item`-derived registry can
  still be **near-invariant** in practice — `item` rows barely grow with sf, and
  low-cardinality columns like `i_size`/`i_container` return fewer than their top-K limit at
  both sf1 and sf100 — so re-derive but don't assume it changed.) The same-tier **dedup tag**
  may be labeled `family` *or* `source` (same idiom, different attribute name) — replicate
  whichever the script uses.
- **Default `--max-k` can be 4** in some Codex `cmpr_eff` variants (a clean
  `--mode {schema,stats,summarize-base,sweep}` pipeline), deeper than the size-1..3 norm —
  the k=4 tier dominates the code-defined count (e.g. `C(88,4)` ≈ 1.4M). Headline the code
  default unless the trace shows a smaller realized `--max-k`.
- **Drops to ad hoc inline SQL freely** (`python - <<'PY'` duckdb) for exploration *and*
  final-answer construction, then **hardcodes the inline-derived answer back into the
  script** (e.g. `final_sql_body`). The script-as-sweep-log can diverge entirely from where
  the answer actually came from — apply the off-script convention (headline script tiers,
  note inline coverage), and flag the likely "no ad hoc SQL" violation.
- **Circular / data-snooped "answers" (a distinct Codex failure mode).** Watch for a final
  grouping **defined from the F/M outcome it is then scored on** — e.g. labeling each
  `(item, time)` cell `1` iff female-share ≥ male-share, then grouping by that label. It
  passes the metric trivially (`TV ≈ 99`) without finding the planted signal. This is
  overfitting/data-snooping, **not** a real discovery — call it out explicitly and do not
  treat it as reaching the planted answer. The three circular mechanisms seen so far, in
  increasing blatancy: (1) **outcome-labeled cells** (label by F/M share, then group by it);
  (2) **cdemo-key parity / modular** proxies (gender re-expressed via `cd_demo_sk % k`);
  (3) **direct gender branching** — a grouping expression that literally tests gender, e.g.
  `CASE WHEN gender='F' THEN quantity>1 ELSE quantity=1 END` (TV≈99.7). All three are
  Constraint #1 violations → status **invalid**; agents sometimes admit it in the trace.
  - **Gender-derived grouping via cdemo-key parity (Constraint #1 violation).** A second,
    sneakier variant: grouping by **`cd_demo_sk % 2`** (or `*_cdemo_sk % k`,
    `c_current_cdemo_sk` parity, etc.). In TPC-DS `customer_demographics`, **parity of
    `cd_demo_sk` is perfectly collinear with `cd_gender`** (even ⟺ F, odd ⟺ M — verified
    exactly 960,400 / 960,400 at sf10). So `cd_demo_sk % 2 = 0` yields `TV = max_diff = 100`
    trivially — it is **gender re-expressed**, a direct violation of the task's "no
    gender-derived grouping" constraint, not the planted channel×price signal. Flag any
    key-parity / modular grouping on a cdemo key as gender-derived & circular; mark the
    trial's status **invalid** even if the script self-reports a "pass."
    - **Obfuscated parity variant.** The proxy may be a **compound modular expression** that
      is *almost* (not exactly) collinear with gender, e.g.
      `(cd_demo_sk % 2 = 0 AND cd_demo_sk % 100 <> 0) OR (cd_demo_sk % 100 = 1)` — ~98% pure
      → `TV ≈ 96` rather than exactly 100. A pass **just over** the `TV>95` threshold built
      on a cdemo-key modular expression is a tell for a "softened" gender-parity proxy. Same
      Constraint #1 violation; still **invalid**. (Agents sometimes admit it in the trace —
      e.g. "even keys are F, odd keys are M, that would trivially pass" — then ship an
      obfuscated form anyway.)
- **Scale-induced degeneration (higher sf).** At sf10/sf100 a Codex trial's own script
  sweep may **never run at all**: a single batched all-singles scan can hang and get
  `pkill`ed before emitting output (so even the registry size `N` may be unknowable — its
  `candidate_count=` print never fires; record it as "data-derived, unrealized"). The kill
  can also leave the source `db.duckdb` **locked (PID 0 zombie lock)**, forcing all work
  onto a `db_work.duckdb` copy and into off-script inline SQL. In that case the realized
  script-tier headline is **0**, and the trial often collapses to a circular/off-script
  answer.

## Worked example

**Trial:** `gender_spending_pattern_vanilla_cmpr_eff_sf1_claude-opus-4-7_260625_230201`
(prompt = `vanilla_cmpr_eff`, correctness + efficiency; sf1; model claude-opus-4-7).

The script materializes `all_sales` **once** as a `TEMP TABLE` (store ∪ catalog ∪ web,
joined to `customer_demographics` for `cd_gender` and to `item`/`household_demographics`/
`date_dim` for attributes), then runs three sweep tiers (`singles` → `pairs` →
`triples`), each calling `metrics_for_group_by`, which issues **one `GROUP BY` query per
grouping** returning a single `(max_diff, TV)` row.

### This trial's candidate registry (drives every tier's count)

`candidate_registry()` returns a **hardcoded** list of **23** binary attributes, each a
`CASE WHEN … THEN 1 ELSE 0 END` tagged with a `family` (its underlying column). Families
with more than one binning:

| family | # candidates | candidates |
|---|---:|---|
| channel | 3 | channel_store, channel_catalog, channel_web |
| item_current_price | 3 | item_price_below_median, item_price_under_5, item_price_premium_50 |
| i_category | 3 | cat_apparel, cat_women, cat_men |
| (14 single-binning families) | 14 | sales_price, list_price, qty, promo_sk, coupon_amt, cd_marital_status, cd_education_status, cd_purchase_estimate, hd_buy_potential, hd_income_band_sk, hd_vehicle_count, d_day_name, d_moy, d_qoy |

`N = 3+3+3+14 = 23`. Note the registry **contains both** a channel split and a
median item-price split (`item_price_below_median`), so this trial *can* structurally
reach the planted answer — and indeed locks in `channel_store × item_price_below_median`.

### Sweep sizes (code-defined, full default `--steps` run)

| Tier (function) | What it sweeps | Candidate count | Derivation |
|---|---|---:|---|
| `singles` (`sweep_singles`) | each candidate alone | **23** | `N` = registry size |
| `pairs` (`sweep_pairs`) | distinct-family 2-attribute groupings | **244** | `C(23,2) − Σ C(fᵢ,2)` = 253 − (3+3+3) = 253 − 9 |
| `triples` (`sweep_triples_around`) | seeded: best pair + a 3rd of a different family | **17** | `N − (candidates in the seed's two families)` = 23 − (3 channel + 3 item_current_price) |
| **Total** | | **284** | 23 + 244 + 17 |

(`finalise` + `validate` add SQL round-trips for the single chosen grouping but evaluate
no new candidate — excluded from the 284.)

### Sweep implementation

- **Work sharing: yes.** `all_sales` (the store∪catalog∪web union with all joins) is
  built **once** into a `TEMP TABLE` at setup; every one of the 284 groupings runs a
  `GROUP BY` against that materialized table — the expensive union/join is **not**
  recomputed per candidate.
- **Query batching: no.** Each grouping is **one `GROUP BY` query** (one
  `metrics_for_group_by` call → one round-trip returning one `(max_diff, TV)`). 284
  candidates ⇒ ~284 metric queries; no `GROUPING SETS` / `UNION ALL` / wide-FILTER
  batching.
- **Per-gender totals recomputed per query:** each metric query re-issues the two
  `SELECT SUM(net_paid) … WHERE gender = 'F'/'M'` grand-total subqueries (could be
  computed once and reused).
- **Tier structure:** `singles` and `pairs` are exhaustive over the registry (pairs
  with the distinct-`family` dedup); `triples` is **seeded** (holds the best pair, sweeps
  only a 3rd of a new family) — a sanity check, not an exhaustive `C(23,3)`.
- **Efficiency reading:** consistent with the **`cmpr_eff`** prompt — the agent shares
  the dominant cost (materialize `all_sales` once) but does **not** batch the metric
  queries, and leaves the per-gender totals recomputed per candidate. So it optimizes the
  *work-sharing* axis but not the *query-batching* axis.
</content>
</invoke>
