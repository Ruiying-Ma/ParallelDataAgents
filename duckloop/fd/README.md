# duckloop

A drop-in wrapper around [`duckdb`](https://duckdb.org/) that adds
templated-sweep helpers for the "run the same query shape many times,
once per parameter combination, and combine the results" pattern, plus
a functional-dependency sweep builder for exploratory schema analysis.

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

`connect()` accepts `memory_limit=` and `threads=` kwargs that emit the
matching `PRAGMA` automatically:

```python
con = duckdb.connect("warehouse.duckdb", read_only=True,
                     memory_limit="8GB", threads=12)
```

Both are capped at `8GB` and `12` threads respectively, regardless of
what the caller passes.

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

## End-to-end example: discovering functional dependencies in a sales schema

```python
import duckloop as duckdb

con = duckdb.connect("warehouse.duckdb", read_only=True,
                     memory_limit="8GB", threads=12)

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
