# duckloop

A drop-in wrapper around [`duckdb`](https://duckdb.org/) that adds
templated-sweep helpers for the "run the same query shape many times,
once per parameter combination, and combine the results" pattern. It is optimized for efficiency — cutting redundant work and
latency on large-scale analytical sweeps.

```python
import duckloop as duckdb            # everything from duckdb is re-exported

con = duckdb.connect("db.duckdb")

con.execute("SELECT 1").df()         # standard duckdb still works
```

The wrapper forwards every method to the underlying
`DuckDBPyConnection`, so anything documented for `duckdb` keeps
working unchanged. The additions are:

| Method | What it does |
| --- | --- |
| `con.loop(template, ...)` | Render `template` once per element of a list / cartesian product, execute the rendered SELECTs at increasing sampling fractions, and stream `(ratio, df)` result slices back as a generator. |
| `con.loop_sql(...)` | Render `template` once per element of a list / cartesian product, return the full SQL with all queries `UNION ALL`-ed together (no execution). |

`connect()` accepts `memory_limit=` and `threads=` kwargs that emit the
matching `PRAGMA` automatically:

```python
con = duckdb.connect("warehouse.duckdb", read_only=True,
                     memory_limit="8GB", threads=8)
```

---

## The `loop` method

```python
con.loop(
    template,
    *,
    prefix="",
    where=None,
    distinct=False,
    **kwargs,
) -> generator of (ratio, pandas.DataFrame)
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
| `prefix` | Names the data the sweep runs over — a single `WITH name AS (...)` CTE, or the name of an existing table. It is materialized once and sampled, and the template reads `name` (see *Reuse expensive work with `prefix`* and *Read results as they stream* below). |
| `where` | `callable(**loop_vars) -> bool`. Skips combinations that return `False`. |
| `distinct` | `True` collapses combinations whose **multiset** of loop-variable values is the same. Useful for symmetric pair sweeps. |

**Returns** a generator that streams `(ratio, df)` result slices — see *Read results as they stream*, below.

### Minimal example

```python
for ratio, df in con.loop(
    """
    SELECT '{c}' AS col,
           count(*)                                         AS n_rows,
           count(DISTINCT {c})                              AS n_distinct,
           sum(CASE WHEN {c} IS NULL THEN 1 ELSE 0 END)    AS n_null
    FROM   sweep
    """,
    prefix="WITH sweep AS (SELECT * FROM orders WHERE order_year = 2024)",
    c=["region", "channel", "promo_id", "shipping_method"],
):
    ...        # each df is one result slice at fraction `ratio`
```

`{c}` is the loop variable (kwarg `c` is a list). `loop` returns a
**generator** — it streams a `(ratio, df)` for each slice of the
sweep as it finishes, so you can read results as they arrive and
`break` when you have enough (see *Read results as they stream*,
below).

### Multi-variable sweeps

Multiple loop variables produce a Cartesian product:

```python
for ratio, df in con.loop(
    "SELECT '{a}' AS dim_a, '{b}' AS dim_b, "
    "count(DISTINCT ({a}, {b})) AS n FROM orders",
    a=DIMS, b=DIMS,
):
    ...        # each (ratio, df) is one result slice
```

Two filters trim the product:

* `where=lambda **vars: ...` skips combinations that don't satisfy the predicate.
* `distinct=True` collapses combinations whose multiset of values is equal.

Upper-triangular pair sweep:

```python
for ratio, df in con.loop(
    "SELECT '{a}' AS a, '{b}' AS b, corr({a}, {b}) AS r FROM orders",
    a=NUM_COLS, b=NUM_COLS,
    where=lambda a, b: a < b,
):
    ...        # each (ratio, df) is one result slice
```

### Reuse expensive work with `prefix`

When every iteration reads the same expensive intermediate — a big join, a heavy aggregation — put it in `prefix` as a single `WITH name AS (...)` CTE and read `name` in the template. It is computed **once** up front and every iteration reuses the result, instead of recomputing it for each query:

```python
for ratio, df in con.loop(
    "SELECT '{c}' AS col, count(*) FROM enriched WHERE {c} = 0",
    prefix="""
        WITH enriched AS (
            SELECT * FROM web_sales JOIN date_dim USING (d_date_sk)
        )
    """,
    c=NUMERIC_COLS,
):
    ...        # each (ratio, df) is one result slice
```

The materialized table lives for the rest of the connection, so other `loop` calls in the same session reuse it too. The CTE body must be self-contained — it can't contain `$name` parameters or `{name}` loop placeholders.

### Read results as they stream

With sampling, `loop` returns a **generator** that streams `(ratio, df)` tuples as the sweep runs, so you can read results **as soon as they are ready** instead of waiting for the whole sweep to finish. `ratio` is the sampling fraction (`0.1` ≈ a 10% sample, `1.0` = the full table); the smaller-sample results arrive first, then the full-table results. Each `df` is **one slice** of the result at that fraction — you receive several per fraction (one per query, grouped into batches when batching is on), so collect the slices you want and `break` once you've seen enough. Each `(ratio, df)` is also printed as it is produced, so you can watch progress without writing any logging yourself.

Inspect each slice as it arrives — print it, log it, collect it, whatever you need — and `break` for whatever reason fits:

```python
for ratio, df in con.loop(
    "SELECT '{c}' AS col, count(DISTINCT {c}) AS n_distinct FROM sweep",
    prefix="WITH sweep AS (SELECT * FROM orders WHERE order_year = 2024)",
    c=["region", "channel", "promo_id"],
):
    print(ratio, df)        # see each result slice as soon as it's ready
    if ...:                 # stop whenever it makes sense to you
        break
```

This makes sampling a cheap way to get an early read on a large sweep, well before a full scan would finish — what you do with that read is up to you.

Sampling happens only when `prefix` names the swept data — a `WITH name AS (...)` CTE, or the name of an existing table — and the template reads that `name`. Your base table is never modified.

### Batched execution

Large sweeps are run in **batches** so DuckDB executes the independent queries together as parallel pipelines — fewer round-trips and lower latency on big sweeps. This is automatic and needs no configuration: express your sweep as one `loop` over many combinations and it is batched for you. Prefer a single wide `loop` over many small ones — many tiny calls give up the parallelism.

---

## Using duckloop efficiently

* **Materialize shared work once.** If every iteration reads the same big join or aggregation, put it in `prefix` as a CTE so it is computed once and reused — never recomputed per query.

* **The sample passes are cheap.** They give you results long before a full scan would finish, and you can `break` out at any point — what you do with an early read is entirely your call.

* **Sweep wide in one call.** Passing all combinations to a single `loop` lets them be batched and run in parallel; many small `loop` calls give up that benefit.

* **Trim the sweep up front.** Use `where` / `distinct` to skip combinations you don't need, rather than generating them and discarding rows from the result afterward.

---

## The `loop_sql` method

```python
con.loop_sql(
    template,
    *,
    prefix="",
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
# SELECT 'region' AS col, count(*) FROM orders WHERE region IS NULL AND d_year = $year
# UNION ALL
# SELECT 'channel' AS col, count(*) FROM orders WHERE channel IS NULL AND d_year = $year
print(params)
# {'year': 2024}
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
for ratio, df in con.loop(
    "SELECT '{c}' AS col, count(*) AS n FROM base WHERE {c} IS NULL",
    prefix="WITH base AS (...)",
    c=cols,
):
    ...        # each (ratio, df) is one result slice
```
