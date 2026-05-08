# duckloop_fd

A drop-in wrapper around [`duckdb`](https://duckdb.org/) that adds
templated-sweep helpers for functional dependency analysis.

```python
import duckloop_fd as duckdb            # everything from duckdb is re-exported

con = duckdb.connect("db.duckdb", read_only=True)

con.execute("SELECT 1").df()         # standard duckdb still works
```

The wrapper forwards every method to the underlying
`DuckDBPyConnection`, so anything documented for `duckdb` keeps
working unchanged. The additions are:

| Method | What it does |
| --- | --- |
| `con.loop(template, ...)` | Render `template` once per element of a list / cartesian product, `UNION ALL` the rendered SQL, execute. |
| `con.loop_sql(...)` | Same as `loop()` but returns the rendered SQL string instead of executing. |
| `con.search_determinant_attributes(source, target, cols)` | Sweep candidate attribute sets and measure how many groups violate functional dependency `cols → target`. Returns group-level and row-level violation stats. |
| `con.count_distinct_values(source, cols)` | Count distinct value combinations for each candidate attribute set, with a `uniqueness_ratio` that measures how close the set is to a unique key. |

`connect()` always applies `PRAGMA memory_limit='4GB'` and `PRAGMA threads=4`
on every new connection:

```python
con = duckdb.connect("warehouse.duckdb", read_only=True)
```

All templated builders accept a `source` argument that is **either
a plain table name or an arbitrary `SELECT`** (auto-wrapped as a CTE).
That single ergonomic lets the caller restrict / label / pre-aggregate
rows inline, without needing to materialize a temp view first.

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
    **kwargs,
) -> DuckDBPyConnection
```

`template` is a SQL string with two kinds of placeholders:

| Syntax | Meaning | Pass as kwarg |
| --- | --- | --- |
| `{name}` | **Loop variable.** The template is rendered once per value. | `name=[...]` (a list) |
| `$name` | **SQL parameter.** Bound at execute time, never substituted into the SQL text. | `name=value` (a scalar) |

The library decides which kwargs are loop variables and which are SQL
parameters by scanning the template for `{...}` placeholders.

### Minimal example

```python
df = con.loop(
    """
    SELECT '{c}' AS col,
           count(DISTINCT {c})   AS n_distinct,
           count(*)              AS total_rows
    FROM   store_sales
    WHERE  ss_quantity > 0
    """,
    c=["ss_store_sk", "ss_item_sk", "ss_promo_sk"],
).df()
```

`{c}` is the loop variable (kwarg `c` is a list). The library renders
three copies of the SELECT, joins them with `UNION ALL`, and executes.

### `prefix` / `suffix`

When every iteration of the loop should reference the **same CTE**,
emit the CTE once via `prefix=` instead of letting it be repeated:

```python
df = con.loop(
    "SELECT '{c}' AS col, count(DISTINCT {c}) AS n FROM base",
    prefix="""
        WITH base AS (
            SELECT ss.*, d.d_year
            FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
        )
    """,
    suffix=" ORDER BY 2 DESC",
    c=CANDIDATE_COLS,
).df()
```

### Multi-variable sweeps

Multiple loop variables produce a Cartesian product:

```python
df = con.loop(
    "SELECT '{a}' AS dim_a, '{b}' AS dim_b, count(DISTINCT ({a}, {b})) AS n FROM base",
    a=DIMS, b=DIMS,
).df()
```

Two filters are available to trim the product:

* `where=lambda **vars: ...` skips combinations that don't satisfy the
  predicate. The lambda is called with the loop variables as kwargs.
* `distinct=True` collapses combinations whose **multiset of values**
  is the same — `(a=x, b=y)` and `(a=y, b=x)` produce one part, not
  two. Useful for symmetric pair sweeps.

Unordered pair sweep (no self-pairs, `(x,y)` and `(y,x)` collapse to one):

```python
df = con.loop(
    "SELECT '{a}' AS a, '{b}' AS b, ... FROM base",
    a=cols, b=cols,
    where=lambda a, b: a != b,
    distinct=True,
).df()
```

### Inspecting the rendered SQL

`loop_sql` does the rendering without executing, returning
`(sql, sql_params)`:

```python
sql, params = con.loop_sql(
    "SELECT '{c}' AS col, count(DISTINCT {c}) AS n FROM base WHERE d_year = $year",
    c=["a", "b"], year=2001,
)
print(sql)
```

### `separator`

Defaults to `"\nUNION ALL\n"`. Override for `UNION` (deduped),
`INTERSECT`, `EXCEPT`, or any other binary set operator.

---

## Templated builders

The builders below are built on top of `loop()` and `loop_sql()`.
They package the SQL idioms that recur in functional dependency
analysis: violation sweeps and attribute-set granularity counts.

### The `source` argument convention

Every builder takes a `source` argument that is **either**:

* a plain identifier — `"my_table"` or `"schema.my_table"` (used directly),
* an arbitrary `SELECT` statement — automatically wrapped as a CTE
  `WITH _src AS (...)` so the builder can reference it many times in
  one statement.

This lets you scope a sweep to a sub-population without a separate
temp-view step:

```python
# Ad-hoc sub-population, defined inline
con.search_determinant_attributes(
    source="""
        SELECT ss.*, d.d_year
        FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
        WHERE d.d_year = 2024
    """,
    target="ss_net_profit",
    cols=["ss_store_sk", "ss_item_sk", "ss_ticket_number"],
)
```

### `search_determinant_attributes`

```python
con.search_determinant_attributes(
    source,
    target,
    cols,
    *,
    depth=1,
    sweep_filter=None,
) -> DataFrame
```

For each candidate attribute set, group `source` by that set and count the
number of distinct values of `target` per group. A group with more than one
distinct target value is a *violation* of the functional dependency
`cols → target`. Returns one row per candidate with both group-level and
row-level violation statistics.

`cols` accepts two shapes:

* **Flat list** (`["x", "y", "z"]`): auto mode. `depth=1` tests each column
  individually; `depth=2` tests every unique unordered pair (self-pairs
  excluded). `O(|cols|)` or `O(|cols|²/2)` SQL branches.
* **Explicit list of sets** (`[["x"], ["x","y"], ["x","y","z"]]`): each entry
  is tested as-is, regardless of size. `depth` is ignored. `O(|sets|)` SQL
  branches.

Pass a pre-joined `SELECT` as `source` to sweep attributes that span multiple
tables without materialising a temp view.

| Parameter | Meaning |
| --- | --- |
| `source` | Table name or inline `SELECT`. At most 5 JOIN keywords are allowed; more raises a `ValueError`. |
| `target` | Column whose functional determination is being tested. |
| `cols` | Flat list (auto mode) or explicit list of column sets. |
| `depth` | Auto mode only. `1` sweeps single columns; `2` sweeps pairs. |
| `sweep_filter` | Auto mode only. `callable(**loop_vars) -> bool`. Columns (depth=1) or pairs (depth=2) for which the predicate returns `False` are skipped. Ignored in explicit mode. |

**Output**

| Column | Meaning |
| --- | --- |
| `attr_set` | String representation of the candidate attribute set. |
| `violations` | Groups with more than one distinct target value. 0 = FD holds exactly. |
| `clean_groups` | Groups with at most one distinct target value (including all-NULL groups). |
| `total_groups` | `violations + clean_groups`. |
| `max_d` | Worst-case distinct target values in a single group. |
| `avg_d` | Average distinct target values per group. |
| `n_violation_rows` | Rows belonging to a violating group. |
| `n_clean_rows` | Rows belonging to a clean group. |
| `total_rows` | `n_violation_rows + n_clean_rows`. |
| `violation_rate` | `violations / total_groups`. |
| `row_violation_rate` | `n_violation_rows / total_rows`. Near-zero means the FD holds for almost all data even if a few groups formally violate it. |

Sorted by `violations` ascending, then `n_violation_rows` ascending, so
exact-FD candidates surface first.

```python
# Auto depth=1: which single column already determines net_profit?
df = con.search_determinant_attributes(
    source="store_sales",
    target="ss_net_profit",
    cols=["ss_store_sk", "ss_item_sk", "ss_promo_sk", "ss_ticket_number"],
    depth=1,
)
df[df["violations"] == 0]  # exact single-column FDs

# Auto depth=2: which column pair fully determines net_profit?
con.search_determinant_attributes(
    source="store_sales",
    target="ss_net_profit",
    cols=["ss_store_sk", "ss_item_sk", "ss_promo_sk", "ss_ticket_number"],
    depth=2,
)

# sweep_filter: skip pairs where one column is a low-cardinality flag
con.search_determinant_attributes(
    source="store_sales",
    target="ss_net_profit",
    cols=["ss_store_sk", "ss_item_sk", "ss_promo_sk", "ss_ticket_number"],
    depth=2,
    sweep_filter=lambda a, b: "sk" in a and "sk" in b,
)

# Explicit mode: test specific sets of any size, including cross-table joins
con.search_determinant_attributes(
    source="""
        SELECT ss.*, d.d_year
        FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
    """,
    target="ss_net_profit",
    cols=[
        ["ss_ticket_number"],
        ["ss_store_sk", "d_year"],
        ["ss_item_sk", "ss_promo_sk"],
    ],
)
```

**Common use cases:**
* Find which single attribute (or minimal set) uniquely determines a derived
  column — i.e., discover functional dependencies in the data.
* Quantify how "close" a near-FD is via `violation_rate` and
  `row_violation_rate` — a low rate may indicate fixable data-quality noise
  rather than a fundamentally wrong hypothesis.
* Sweep cross-table attribute combinations when the determinant may span
  multiple joined tables.

### `count_distinct_values`

```python
con.count_distinct_values(
    source,
    cols,
    *,
    depth=1,
    sweep_filter=None,
) -> DataFrame
```

For each attribute set in `cols`, count how many distinct value combinations
appear in `source`. The `uniqueness_ratio` output tells you how close a
candidate is to being a unique key: 1.0 means the set identifies every row
uniquely.

`cols` accepts the same two shapes as `search_determinant_attributes`:
a flat list (auto mode, `depth=1` or `depth=2`) or an explicit list of
column sets of any size.

| Parameter | Meaning |
| --- | --- |
| `source` | Table name or inline `SELECT`. At most 5 JOIN keywords are allowed; more raises a `ValueError`. |
| `cols` | Flat list (auto mode) or explicit list of column sets. |
| `depth` | Auto mode only. `1` sweeps single columns; `2` sweeps pairs. |
| `sweep_filter` | Auto mode only. `callable(**loop_vars) -> bool`. Columns (depth=1) or pairs (depth=2) for which the predicate returns `False` are skipped. Ignored in explicit mode. |

**Output**

`attr_set, n_distinct, total_rows, uniqueness_ratio`

Sorted by `n_distinct` descending (most granular candidates first).

```python
# How many distinct values does each column have?
con.count_distinct_values(
    source="store_sales",
    cols=["ss_store_sk", "ss_item_sk", "ss_promo_sk", "ss_ticket_number"],
    depth=1,
)

# Explicit sets of varying size
con.count_distinct_values(
    source="store_sales",
    cols=[
        ["ss_ticket_number"],
        ["ss_store_sk", "ss_item_sk"],
        ["ss_store_sk", "ss_item_sk", "ss_promo_sk"],
    ],
)
```

**Common use cases:**
* Understand the granularity of candidate attribute sets before running a
  full FD sweep — a set with `uniqueness_ratio = 1.0` is already a unique
  key and trivially determines everything.
* Compare how much additional discrimination each extra attribute provides
  (e.g. does adding `ss_promo_sk` to `ss_store_sk, ss_item_sk` increase
  `n_distinct` meaningfully?).
* Quickly rule out low-cardinality columns that cannot possibly determine
  a high-cardinality target.

---

## What it does *not* do

* **No string interpolation of SQL parameters.** Anything passed via
  `$name` goes through duckdb's prepared-statement binding, the same
  as `con.execute(sql, params)`.
* **No identifier quoting.** Loop variables and template-substituted
  values are inserted with `str.format`, so the value is whatever you
  put in the list. If you pass user-controlled column names through
  any builder, validate them yourself first — the same advice as
  building any SQL with f-strings.
* **No template caching.** Each call re-renders. The cost is
  negligible compared to query execution.
* **No hidden iteration / driver layer.** The templated builders
  package recurring SQL idioms; they don't decide *what* to ask. The
  caller composes them into a workflow.

---

## Why this exists

The pattern this replaces (paraphrased from a real analysis module):

```python
parts = []
for c in cols:
    parts.append(f"""
        SELECT '{c}' AS col, ...
        FROM base WHERE {c} <> 0
    """)
sql = enriched_base_cte() + "\nUNION ALL\n".join(parts)
df  = con.execute(sql, {"year": year}).df()
```

becomes:

```python
df = con.loop(
    "SELECT '{c}' AS col, ... FROM base WHERE {c} <> 0",
    prefix=enriched_base_cte(),
    c=cols, year=year,
).df()
```

And the same idiom, repeated for FD violation sweeps and attribute-set
granularity counts, becomes one of the two builders above instead of a
fresh hand-rolled query each time.
