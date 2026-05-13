# duckloop

A drop-in wrapper around [`duckdb`](https://duckdb.org/) that adds
templated-sweep helpers for the "run the same query shape many times,
once per parameter combination, and combine the results" pattern, plus
a functional-dependency sweep builder and a partition-based aggregate
sweep API for exploratory analysis.

```python
import duckloop as duckdb            # everything from duckdb is re-exported

con = duckdb.connect("db.duckdb", read_only=True)

con.execute("SELECT 1").df()         # standard duckdb still works
```

The wrapper forwards every method to the underlying
`DuckDBPyConnection`, so anything documented for `duckdb` keeps
working unchanged. The additions are:

| Method | What it does |
| --- | --- |
| `con.loop(template, ...)` | Render `template` once per element of a list / cartesian product, execute in batches of `UNION ALL` queries, concatenate results. |
| `con.loop_sql(...)` | Render `template` once per element of a list / cartesian product, return the full SQL with all queries `UNION ALL`-ed together (no execution, no batching). |
| `con.search_attributes(source, target, cols)` | Sweep candidate column sets and measure whether each set functionally determines `target`. Optional binning, extra metrics, and sampling. |
| `con.search_conjunctions(source, target, predicates, conj_depth=2)` | Predicate-agnostic AND-conjunction sweep over a candidate predicate list. |
| `con.partition_query(source, query, partitions)` | Run an arbitrary aggregate `query` once per labelled predicate; stack the results with a `partition` column. |
| `con.partition_query_by_values(source, query, cols, ...)` | Sweep distinct values of each column in `cols` and delegate to `partition_query`. |
| `con.partition_query_by_relational(source, query, cols, ops=..., ...)` | Sweep `A op B` predicates over column pairs and delegate to `partition_query`. |
| `con.partition_query_by_bins(source, query, cols, n_bins=10)` | Sweep quantile-bucket ranges of each column and delegate to `partition_query`. |
| `con.partition_query_sweep(source, query, categorical=, continuous=, relational=, rank_by=, top_k=20, sample_frac=0.1, seed=42, prune_predicate=None, sample_results_path="partition_sweep_sample_results.csv")` | Unified categorical / continuous / relational sweep over one `(source, query)`, optionally globally ranked. When `rank_by` is set, runs a two-stage scoring path by default: rank candidates on a bernoulli sample (`sample_frac`, default 10 %, seed 42), then re-score the top `2*top_k` finalists on the full source. Pass `sample_frac=None` to disable, or `top_k=None` to skip the trim and the sampling. `prune_predicate` is a SQL predicate (sampled mode only) applied to the Stage 1 sample-scored frame before ranking, so partitions whose sample-stage metrics fail the predicate never occupy a slot in the shortlist. `sample_results_path` (sampled mode only) writes the post-prune Stage 1 metrics frame to that CSV path; defaults to a file in the current directory, pass `None` to disable. |

`connect()` accepts `memory_limit=` and `threads=` kwargs that emit the
matching `PRAGMA` automatically:

```python
con = duckdb.connect("warehouse.duckdb", read_only=True,
                     memory_limit="8GB", threads=8)
```

Both default to `8GB` and `8` threads respectively, and are capped at
those values regardless of what the caller passes.

All builders accept a `source` argument that is **either a plain table
name or an arbitrary `SELECT`** (auto-wrapped as a CTE). That single
ergonomic lets the caller restrict / label / pre-aggregate rows inline,
without needing to materialise a temp view first:

```python
con.search_attributes(
    source="""
        SELECT * FROM orders
        WHERE status = 'shipped' AND order_year = 2024
    """,
    target="region",
    cols=["customer_id", "warehouse_id"],
)
```

---

## The `loop` method

```python
con.loop(
    template,
    *,
    prefix="",
    suffix="",
    separator="\nUNION ALL\n",
    where=None,
    distinct=False,
    batch_size=4,
    **kwargs,
) -> pandas.DataFrame
```

`template` is a SQL string with two kinds of placeholders:

| Syntax | Meaning | Pass as kwarg |
| --- | --- | --- |
| `{name}` | **Loop variable.** The template is rendered once per value. | `name=[...]` (a list) |
| `$name` | **SQL parameter.** Bound at execute time, never substituted into the SQL text. | `name=value` (a scalar) |

The library decides which kwargs are loop variables and which are SQL
parameters by scanning the template for `{...}` placeholders.

| Parameter | Meaning |
| --- | --- |
| `template` | SQL string with `{name}` loop placeholders and/or `$name` SQL parameters. |
| `prefix` | Emitted once before the union. Use it for a CTE all iterations reference. If `prefix` is exactly one `WITH name AS (body)` CTE, it is materialised as a temp table before batched queries run and dropped afterwards — avoiding repeated CTE re-evaluation across batches. |
| `suffix` | Emitted once after the union (e.g. `ORDER BY`, `LIMIT`). When `batch_size` is set, applied after all batches are concatenated in-memory. |
| `separator` | Defaults to `"\nUNION ALL\n"`. Override for `UNION`, `INTERSECT`, `EXCEPT`, or any other binary set operator. |
| `where` | `callable(**loop_vars) -> bool`. Skips combinations that return `False`. |
| `distinct` | `True` collapses combinations whose **multiset** of loop-variable values is the same. Useful for symmetric pair sweeps. |
| `batch_size` | Number of rendered parts per UNION ALL query. Default `4`. `None` sends all parts in one query. `1` is fully sequential. |

Returns a `pandas.DataFrame`.

### Minimal example

```python
df = con.loop(
    """
    SELECT '{c}' AS col,
           count(*)                                         AS n_rows,
           count(DISTINCT {c})                              AS n_distinct,
           sum(CASE WHEN {c} IS NULL THEN 1 ELSE 0 END)    AS n_null
    FROM   orders
    WHERE  d_year = $year
    """,
    c=["region", "channel", "promo_id", "shipping_method"],
    year=2024,
)
```

`{c}` is the loop variable (kwarg `c` is a list); `$year` is a DuckDB
SQL parameter (kwarg `year` is a scalar). The library renders four
copies of the SELECT, joins them with `UNION ALL`, and executes with
`year=2024` bound the normal DuckDB way.

### `prefix` and `suffix`

When every iteration should reference the **same CTE**, emit it once
via `prefix=` instead of repeating it inside the template:

```python
df = con.loop(
    "SELECT '{c}' AS col, count(*) FROM enriched WHERE {c} = 0",
    prefix="""
        WITH enriched AS (
            SELECT * FROM web_sales JOIN date_dim USING (d_date_sk)
        )
    """,
    suffix=" ORDER BY 2 DESC",
    c=NUMERIC_COLS,
)
```

### Multi-variable sweeps

Multiple loop variables produce a Cartesian product:

```python
df = con.loop(
    "SELECT '{a}' AS dim_a, '{b}' AS dim_b, "
    "count(DISTINCT ({a}, {b})) AS n FROM orders",
    a=DIMS, b=DIMS,
)
```

Two filters trim the product:

* `where=lambda **vars: ...` skips combinations that don't satisfy the predicate.
* `distinct=True` collapses combinations whose multiset of values is equal.

Upper-triangular pair sweep:

```python
df = con.loop(
    "SELECT '{a}' AS a, '{b}' AS b, corr({a}, {b}) AS r FROM orders",
    a=NUM_COLS, b=NUM_COLS,
    where=lambda a, b: a < b,
)
```

### `batch_size`

By default `loop` executes 4 rendered parts per `UNION ALL` query.
This keeps individual SQL strings short and lets DuckDB plan each batch
quickly, while the Python overhead of batching is negligible.

```python
# Single query — smallest round-trip count, largest SQL string
con.loop(..., batch_size=None)

# Sequential — one query per combination; useful for debugging
con.loop(..., batch_size=1)
```

---

## The `loop_sql` method

```python
con.loop_sql(
    template,
    *,
    prefix="",
    suffix="",
    separator="\nUNION ALL\n",
    where=None,
    distinct=False,
    **kwargs,
) -> tuple[str, dict]
```

Renders the looped SQL **without executing it**. Returns
`(sql, sql_params)` where `sql_params` contains only the scalar kwargs
that were not loop variables — i.e. the ones intended as `$name`
DuckDB parameters.

Useful for inspecting the generated SQL before running it:

```python
sql, params = con.loop_sql(
    "SELECT '{c}' AS col, count(*) FROM orders WHERE {c} IS NULL AND d_year = $year",
    c=["region", "channel"],
    year=2024,
)
print(sql)
# WITH ...
# SELECT 'region' AS col, count(*) FROM orders WHERE region IS NULL AND d_year = $year
# UNION ALL
# SELECT 'channel' AS col, count(*) FROM orders WHERE channel IS NULL AND d_year = $year
print(params)
# {'year': 2024}
```

Note: `loop_sql` has no `batch_size` parameter — it renders all parts
in one string, regardless of how many there are.

---

## The `search_attributes` method

```python
con.search_attributes(
    source,
    target,
    *,
    cols,
    depth=1,
    bin_cols=None,
    inner_metrics="",
    extra_metrics="",
    suffix="",
    sample=None,
) -> pandas.DataFrame
```

For each candidate column set C in `cols`, groups `source` by C and
counts the number of distinct values of `target` per group. A group
with more than one distinct target value is a *violation* of the
functional dependency `C → target`. Returns one row per candidate.

### Parameters

| Parameter | Meaning |
| --- | --- |
| `source` | Table name or inline `SELECT`. |
| `target` | Column whose functional determination is being tested. |
| `cols` | Flat list of column names (auto mode) or list of lists/tuples (explicit mode). |
| `depth` | Auto mode only. `1` tests every single column; `2` tests every unordered pair (upper triangle). Default `1`. |
| `bin_cols` | `{col: k}` map. Columns listed here are replaced by `NTILE(k)` buckets before grouping — useful for continuous numeric columns that should not be grouped on their exact values. |
| `inner_metrics` | Extra SQL expressions added to the inner `GROUP BY` SELECT alongside `ndv` (e.g. `"COUNT(*) AS group_size"`). |
| `extra_metrics` | Extra SQL expressions added to the outer per-C SELECT; may reference `ndv` and any `inner_metrics` columns (e.g. `"MAX(ndv) AS max_ndv, AVG(group_size) AS avg_group_size"`). |
| `suffix` | SQL applied to the combined result of all per-C queries after they are `UNION ALL`-ed together (e.g. `ORDER BY`, `LIMIT`, `WHERE violates_fd = FALSE`). |
| `sample` | Fraction of source rows to use (0 < sample ≤ 1). Run the FD sweep on a Bernoulli sample of the source for faster, approximate results on large tables. `sample=1` is treated as `sample=None` (full table, no sampling). Default `None`. |

### `cols` shapes

**Auto mode** — pass a flat list of column name strings:

```python
# depth=1: test each column individually
cols=["customer_id", "region", "product_id"]

# depth=2: test every unordered pair
cols=["customer_id", "region", "product_id"]  # + depth=2
```

**Explicit mode** — pass a list of lists (or tuples). `depth` is ignored:

```python
cols=[
    ["customer_id"],
    ["customer_id", "region"],
    ["product_id", "warehouse_id"],
]
```

### Output

One row per candidate column set:

| Column | Meaning |
| --- | --- |
| `determinant_cols` | Comma-joined names of the candidate column set C. |
| `violates_fd` | `True` if any C-group has more than one distinct target value; `False` if the FD holds exactly. |
| *(extra columns)* | Any columns produced by `extra_metrics`. |

Use `suffix=` to filter and rank directly in SQL:

```python
# Only exact FD candidates
con.search_attributes(..., suffix="WHERE violates_fd = FALSE")

# Top-10 by worst-case NDV
con.search_attributes(..., extra_metrics="MAX(ndv) AS max_ndv",
                      suffix="ORDER BY max_ndv ASC LIMIT 10")
```

### Sampling

Use `sample` to trade accuracy for speed on large tables: the FD sweep
runs on a fraction of the rows and returns approximate results faster
than a full scan.

```python
# Use 20 % of the table for a quick scan
con.search_attributes(source="large_table", target="region",
                      cols=COLS, sample=0.2)
```

### Examples

**Auto depth=1**: which single column already determines `region`?

```python
df = con.search_attributes(
    source="orders",
    target="region",
    cols=["customer_id", "warehouse_id", "product_id", "promo_id"],
    depth=1,
)
df[df["violates_fd"] == False]
```

**Auto depth=2**: which column pair fully determines `region`?

```python
con.search_attributes(
    source="orders",
    target="region",
    cols=["customer_id", "warehouse_id", "product_id", "promo_id"],
    depth=2,
)
```

**Explicit mode**: test specific sets of any size:

```python
con.search_attributes(
    source="""
        SELECT o.*, d.d_year
        FROM orders o JOIN date_dim d ON o.date_sk = d.d_date_sk
    """,
    target="net_profit",
    cols=[
        ["ticket_number"],
        ["store_id", "d_year"],
        ["item_id", "promo_id"],
    ],
)
```

**Continuous columns**: bin `amount` into 20 quantile buckets before grouping:

```python
con.search_attributes(
    source="orders",
    target="region",
    cols=["customer_id", "amount"],
    bin_cols={"amount": 20},
)
```

**Extra metrics**: expose the worst-case NDV per candidate:

```python
con.search_attributes(
    source="orders",
    target="net_profit",
    cols=["store_id", "item_id", "promo_id"],
    inner_metrics="COUNT(*) AS group_size",
    extra_metrics="MAX(ndv) AS max_ndv, AVG(group_size) AS avg_group_size",
    suffix="ORDER BY max_ndv ASC",
)
```

**Sampling**: quick scan on 10 % of the data, then full pass on the
top candidates (manual two-stage workflow):

```python
# Stage 1: coarse scan
coarse = con.search_attributes(
    source="large_table", target="label",
    cols=ALL_COLS, sample=0.1,
    suffix="ORDER BY violates_fd ASC",
)
top = coarse[coarse["violates_fd"] == False]["determinant_cols"].tolist()

# Stage 2: confirm on full data
con.search_attributes(
    source="large_table", target="label",
    cols=[[c] for c in top],
)
```

**Common use cases:**

* Find which single attribute (or minimal set) uniquely determines a
  derived column — i.e., discover functional dependencies in the data.
* Quantify how "close" a near-FD is: `extra_metrics="MAX(ndv) AS max_ndv"`
  tells you the worst-case disambiguation cost even when `violates_fd = True`.
* Sweep cross-table attribute combinations when the determinant may span
  multiple joined tables — pass the join as `source`.
* Use `suffix="WHERE violates_fd = FALSE ORDER BY determinant_cols"` to
  enumerate all exact FDs in a single call.

---

## `partition_query` and friends

```python
con.partition_query(
    source,
    query,                           # SQL referencing the partitioned source as {src}
    partitions,                      # dict[label, predicate]
) -> DataFrame
```

Run an existing aggregate query once per partition predicate and stack
the results with a leading `partition` label column. The query
references the partitioned source via the `{src}` placeholder; for
each `(label, predicate)` entry the builder substitutes `{src}` with
the source filtered by that predicate, prefixes a `'<label>' AS
partition` column, and `UNION ALL`s the parts.

```python
con.partition_query(
    source="store_sales JOIN date_dim USING (d_date_sk) "
           "JOIN item USING (i_item_sk)",
    query="""
        SELECT d_moy AS month, SUM(ss_net_profit) AS net_profit
        FROM {src}
        GROUP BY d_moy
        ORDER BY d_moy
    """,
    partitions={
        "all":     "TRUE",
        "online":  "i_category = 'Books'",
        "shoes":   "i_category = 'Shoes'",
    },
)
# columns: partition, month, net_profit
```

The constraint is that your existing query must reference the
partitioned source as `{src}` rather than by hard-coded table name. If
the query joins multiple tables and the predicate only applies to one
of them, write that one as `{src}` and leave the rest alone.

### Sweep wrappers

Three thin wrappers build the `partitions` dict from a sweep spec and
delegate to `partition_query`. Use these when you want "the same
aggregate per categorical value", "per A op B inequality", or "per
quantile bucket" without hand-writing the dict:

```python
# One partition per distinct value (top-K most frequent per column)
con.partition_query_by_values(
    source=SRC, query=QUERY,
    cols=["i_category", "ss_store_sk"],
    top_k=10,                        # cap per-column distinct values
    min_count=100,                   # drop rare values
)

# One partition per (column-pair, op) inequality
con.partition_query_by_relational(
    source=SRC, query=QUERY,
    cols=[("ss_list_price", "ss_sales_price")],
    ops=("<", ">"),
)

# One partition per quantile bucket of each column
con.partition_query_by_bins(
    source=SRC, query=QUERY,
    cols=["ss_quantity", "ss_sales_price"],
    n_bins=10,
)
```

Each returns the same shape as `partition_query`: a `partition` label
column (formatted as `"col=value"`, `"a op b"`, or `"col q{i}/{n} [lo,
hi]"`) prepended to the user query's columns.

The wrappers compose: pass an inline `SELECT` as `source` to scope
the sweep, pass any aggregate query (groupbys, joins, window functions)
as `query`.

### Unified sweep + rank: `partition_query_sweep`

`partition_query_sweep` runs the categorical / continuous / relational
wrappers over a *single* `(source, query)` pair, optionally ranks the
combined result globally, and trims to a top-K. The source is
materialized once and reused across all three sub-sweeps:

```python
df = con.partition_query_sweep(
    source=INNER_JOIN_SQL,
    query=SCORE_QUERY_TEMPLATE,                      # one row per partition
    categorical={"cols": CAT_COLS, "top_k": 200, "min_count": 10},
    continuous={"cols": NUM_COLS, "n_bins": 10},
    relational={"cols": NUM_PAIRS, "ops": ("<", "<=", ">", ">=")},
    rank_by=[("impact", "desc")],
    top_k=20,
)
# columns: kind, partition, <user query columns>
```

Each kwarg is forwarded as `**kwargs` to the matching wrapper; omit a
kind to skip it. Output rows carry a leading `kind` column
(`"categorical"` | `"continuous"` | `"relational"`) followed by the
usual `partition` label and the user query's columns.

`rank_by` accepts a column name, a `"+col"` / `"-col"` string, or a
sequence of `(col, "asc"|"desc")` tuples — same convention as
`pandas.sort_values`. Because ranking is column-based, the user's
`query` MUST produce exactly one row per partition; multi-row output
raises. Without `rank_by` the call returns the raw stacked frame and
the query may emit any shape; passing `top_k` without `rank_by` is an
error.

**Two-stage sampled mode (default when ranked).** When `rank_by` is
set, the sweep runs a two-stage scoring path by default —
`sample_frac` defaults to `0.1` (10 % bernoulli sample), `top_k`
defaults to `20`, and `seed` defaults to `42` for reproducibility:

1. Predicates are constructed once against the **full** source so
   selection criteria (top-K values, quantile bins, relational pairs)
   reflect the true distribution.
2. The per-partition aggregate runs against a fresh bernoulli sample
   of the source, ranked by `rank_by`, and the top `2 * top_k`
   partitions are kept.
3. Those finalists are re-scored against the full source, ranked
   again, and the top `top_k` are returned.

To opt out and run the full source on every partition, pass
`sample_frac=None`:

```python
df = con.partition_query_sweep(
    source=INNER_JOIN_SQL,
    query=SCORE_QUERY_TEMPLATE,
    categorical={...}, continuous={...}, relational={...},
    rank_by=[("impact", "desc")],
    top_k=20,
    sample_frac=None,               # disable two-stage scoring
)
```

Use `seed=<int>` to make the bernoulli sample reproducible.

Only `2 * top_k` partitions ever touch the full source on the second
pass, so the speedup is roughly `1 / sample_frac` for the candidates
that don't make the shortlist. The trade-off is selection accuracy:
a partition whose sample-stage score is misleading (e.g. due to an
unlucky split) will not make the top `2 * top_k` shortlist and is
permanently lost. Choose `sample_frac` large enough that ranking on
the sample is statistically meaningful for your metric.

The two-stage path activates only when both `rank_by` and `top_k`
are set; calls without `rank_by` (raw-mode) or that explicitly set
`top_k=None` ignore `sample_frac` and run the single-pass path.
`sample_frac` must lie in `(0, 1]`. The temp sample table is dropped
automatically.

**Pruning sample-stage candidates: `prune_predicate`.** The two-stage
path also accepts `prune_predicate`, a SQL predicate evaluated against
the Stage 1 metrics frame *before* ranking and Stage 2 re-scoring on
the full source. The predicate sees the final sweep schema — `kind`,
`partition`, and the user query's output columns — so partitions
whose sample-stage metrics fail the predicate are dropped before they
can occupy a slot in the `2 * top_k` shortlist:

```python
df = con.partition_query_sweep(
    source=INNER_JOIN_SQL,
    query=SCORE_QUERY_TEMPLATE,
    categorical={...}, continuous={...}, relational={...},
    rank_by=[("impact", "desc")],
    top_k=20,
    prune_predicate="count >= 100 AND impact IS NOT NULL",
)
```

This is the right place for cheap "obviously not interesting"
filters (sparse partitions, NULL metrics, the wrong sign of impact),
freeing the shortlist for partitions that could realistically win on
the full source. `prune_predicate` only applies in two-stage sampled
mode; passing it without `sample_frac`, `rank_by`, and `top_k`
raises.

**Saving the Stage 1 sample-scored frame: `sample_results_path`.**
The two-stage path also writes the intermediary sample-stage metrics
to disk so you can inspect what the sampler considered, what
`prune_predicate` filtered out, and which partitions were on the
bubble of the `2 * top_k` shortlist. The frame written is the
post-prune Stage 1 frame (after `prune_predicate`, before the
shortlist trim) with the same columns as the final return value:
`kind`, `partition`, and the user query's output columns.

```python
df = con.partition_query_sweep(
    source=INNER_JOIN_SQL,
    query=SCORE_QUERY_TEMPLATE,
    categorical={...}, continuous={...}, relational={...},
    rank_by=[("impact", "desc")],
    top_k=20,
    sample_results_path="my_run/stage1_scores.csv",  # or None to skip
)
```

`sample_results_path` defaults to `"partition_sweep_sample_results.csv"`
in the current working directory, so unless you opt out with
`sample_results_path=None` every two-stage run leaves a CSV behind.
Single-pass calls (no `sample_frac`, or `top_k=None`, or no
`rank_by`) ignore the parameter -- there is no sample stage to save.

**Common applications:**

* "Net profit per month" run for every channel / category / promo /
  region in a single round-trip.
* Recreate a dashboard's trend chart per cohort to see which subgroup
  drives an anomaly -- categorical, inequality, or quantile-bucket
  cohorts -- without rewriting the trend SQL each time.
* Compare a metric's shape across the top-K values of a column without
  hand-typing the predicates.

---

## `search_conjunctions`

```python
con.search_conjunctions(
    source,
    target_predicate,
    predicates,                 # list[str] of boolean SQL
    *,
    conj_depth=2,               # combination size
    min_match=1,
    max_combos=None,            # raise if too many combos; None = unbounded
) -> DataFrame
```

Take any list of boolean SQL predicates and evaluate every
`conj_depth`-sized AND combination against `target_predicate`. Useful
for refining the top-K from a partition sweep into higher-order
conjunctions, or mixing predicate types (relational, categorical,
range) in one combined sweep.

```python
preds = [
    "b_hd_dep_count < c_hd_dep_count",
    "b_ib_upper_bound > c_ib_upper_bound",
    "b_ib_lower_bound > c_ib_lower_bound",
    "b_hd_vehicle_count > c_hd_vehicle_count",
]
con.search_conjunctions(
    source=CROSS_SALES_SOURCE,
    target_predicate="syear = 2002 AND ss_wholesale_cost > 53",
    predicates=preds,
    conj_depth=2,
    max_combos=20,
)
```

`C(N, k)` grows fast — pass a small `predicates` list (typically the
top-K of a prior sweep) and use `max_combos` as a guardrail.

**Output**: `predicate, match, nonmatch, share` (sorted by match desc).
The predicate string is the AND-joined SQL of the combination, ready
to use as a `WHERE` clause or feed back into `partition_query`.

---

## End-to-end example: discovering functional dependencies in a sales schema

```python
import duckloop as duckdb

con = duckdb.connect("warehouse.duckdb", read_only=True,
                     memory_limit="8GB", threads=8)

# 1. Which single column already determines net_profit?
single = con.search_attributes(
    source="store_sales",
    target="ss_net_profit",
    cols=["ss_store_sk", "ss_item_sk", "ss_promo_sk",
          "ss_ticket_number", "ss_customer_sk"],
    depth=1,
    extra_metrics="MAX(ndv) AS max_ndv",
    suffix="ORDER BY max_ndv ASC",
)
print(single[single["violates_fd"] == False])

# 2. Which column pair fully determines net_profit?
pairs = con.search_attributes(
    source="store_sales",
    target="ss_net_profit",
    cols=["ss_store_sk", "ss_item_sk", "ss_promo_sk", "ss_ticket_number"],
    depth=2,
    suffix="WHERE violates_fd = FALSE",
)
print(pairs)

# 3. Does a cross-table join help? Test specific sets spanning two tables.
cross = con.search_attributes(
    source="""
        SELECT ss.*, d.d_year
        FROM store_sales ss
        JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
    """,
    target="ss_net_profit",
    cols=[
        ["ss_ticket_number"],
        ["ss_store_sk", "d_year"],
        ["ss_item_sk", "ss_promo_sk", "d_year"],
    ],
)
print(cross)

# 4. Continuous amount column: bin into 20 quantile buckets
binned = con.search_attributes(
    source="store_sales",
    target="ss_net_profit",
    cols=["ss_store_sk", "ss_wholesale_cost"],
    bin_cols={"ss_wholesale_cost": 20},
    inner_metrics="COUNT(*) AS group_size",
    extra_metrics="MAX(ndv) AS max_ndv, AVG(group_size) AS avg_group_size",
)
print(binned.sort_values("max_ndv"))

# 5. Top-5 candidates by worst-case NDV.
top5 = con.search_attributes(
    source="store_sales",
    target="ss_net_profit",
    cols=["ss_store_sk", "ss_item_sk", "ss_promo_sk",
          "ss_ticket_number", "ss_customer_sk"],
    depth=2,
    extra_metrics="MAX(ndv) AS max_ndv",
    suffix="ORDER BY max_ndv ASC LIMIT 5",
)
print(top5)
```

---

## What it does *not* do

* **No string interpolation of SQL parameters.** Anything passed via
  `$name` goes through DuckDB's prepared-statement binding, the same
  as `con.execute(sql, params)`.
* **No identifier quoting.** Loop variables and template-substituted
  values are inserted with `str.format`, so the value is whatever you
  put in the list. If you pass user-controlled column names through
  any builder, validate them yourself first — the same advice as
  building any SQL with f-strings.
* **No template caching.** Each call re-renders. The cost is negligible
  compared to query execution.
* **No hidden iteration / driver layer.** The builders package recurring
  SQL idioms; they don't decide *what* to ask. The caller composes them
  into a workflow.
* **No FD repair or schema modification.** `search_attributes` is
  read-only: it reports violations but does not deduplicate, normalise,
  or alter any data.

---

## Why this exists

The pattern this replaces (paraphrased from a real analysis module):

```python
parts = []
for c in cols:
    parts.append(f"""
        SELECT '{c}' AS col, count(*) AS n
        FROM base WHERE {c} IS NULL
    """)
sql = "WITH base AS (...)\n" + "\nUNION ALL\n".join(parts)
df  = con.execute(sql).df()
```

becomes:

```python
df = con.loop(
    "SELECT '{c}' AS col, count(*) AS n FROM base WHERE {c} IS NULL",
    prefix="WITH base AS (...)",
    c=cols,
)
```

And the same idiom, repeated for functional-dependency sweeps over
dozens of column combinations, becomes:

```python
df = con.search_attributes(
    source="base",
    target="label",
    cols=cols, depth=2,
    suffix="WHERE violates_fd = FALSE ORDER BY determinant_cols",
)
```

instead of hand-rolling nested GROUP BY / COUNT DISTINCT queries for
every candidate, managing batching, and assembling the result manually.
