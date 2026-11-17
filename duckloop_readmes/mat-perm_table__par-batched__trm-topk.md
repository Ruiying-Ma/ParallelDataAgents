# duckloop

A drop-in wrapper around [`duckdb`](https://duckdb.org/) for the
"run the same query shape many times" pattern. Whenever you would otherwise write a
Python loop that builds SQL strings and calls `con.execute` once per
combination, call **`con.loop`** instead: describe the sweep once and
duckloop runs the whole thing for you, with three efficiency levers built
in.

**Three levers to make a large sweep cheap — reach for them, not a hand-written loop:**

* **Materialization** — compute a shared subquery (a big join, a heavy aggregation) **once** and have every iteration reuse it, instead of recomputing it per query. (Only inside `loop`; plain `con.execute` does not auto-materialize.)
* **Parallelism** — hand the *entire* set of queries to a single `loop` call so DuckDB runs them together as parallel batches, instead of one-at-a-time round-trips.
* **Trimming** — when you only want the best few queries, pass `top_k`/`order_by` to `loop` instead of fetching every result and ranking it yourself in Python; `loop` prunes on a cheap sample so the full scan runs only for the survivors.

The one method you call is **`con.loop`**:

| Method | What it does |
| --- | --- |
| `con.loop(template, ...)` | Render `template` once per element of a list / cartesian product and return the rows as one DataFrame — every query's rows by default, globally sorted when you pass `order_by`, or just the top-`k` queries (pruned on a cheap sample first) when you also pass `top_k`. |

Everything else is plain `duckdb` — the wrapper forwards every other
method to the underlying `DuckDBPyConnection`, and `connect()` adds
`memory_limit=` / `threads=` kwargs that emit the matching `PRAGMA`:

```python
import duckloop as duckdb            # everything from duckdb is re-exported

con = duckdb.connect("warehouse.duckdb", read_only=True,
                     memory_limit="8GB", threads=8)

con.execute("SELECT 1").df()         # standard duckdb still works
```

---

## `loop` — your default for every sweep

Reach for `loop` any time you would loop in Python to run "the same
query, once per X." You write the query shape **once** as a template,
list the values to sweep, and `loop` renders and batches the results
back — no per-query string-building, batching, or result-stitching on
your side.

```python
con.loop(
    template,
    *,
    prefix="",
    where=None,
    distinct=False,
    top_k=None,
    order_by=None,
    **kwargs,
) -> pandas.DataFrame
```

`template` is one SQL statement with two kinds of placeholders:

| Syntax | Meaning | Pass as kwarg |
| --- | --- | --- |
| `{name}` | **Loop variable** — `loop` renders the template once per value in the list. | `name=[...]` (a list) |
| `$name` | **SQL parameter** — bound at execute time, never substituted into the SQL text. | `name=value` (a scalar) |

`loop` decides which kwargs are loop variables and which are SQL
parameters by scanning the template for `{...}` placeholders.

| Parameter | Use it to |
| --- | --- |
| `template` | Describe the query shape once, with `{name}` loop placeholders and/or `$name` SQL parameters. |
| `prefix` | Name the data the sweep runs over — a `WITH name AS (...)` CTE or an existing table name — so it is materialized once and the prune sample is drawn from it, with the template reading `name` (see *Materialization* and *Trimming* below). |
| `where` | Skip combinations before they run: `callable(**loop_vars) -> bool`; combos returning `False` are dropped. |
| `distinct` | Collapse combinations whose **multiset** of loop-variable values is the same — e.g. symmetric pair sweeps. |
| `top_k` | Keep only the top `k` queries by `order_by` (requires `order_by`). Omit to keep every query. **Ties included** — if the `k`-th query ties later ones on the `order_by` key, those are kept too, so the result can exceed `k` rows (see *Trimming* below). |
| `order_by` | A list of `(column, 'asc'\|'desc')` pairs over the queries' shared output columns (a bare `'column'` string means ascending). With `top_k` it ranks which queries to keep; without `top_k` it just globally sorts the full result. Omit to return rows unordered (see *Trimming* below). |

**Returns** a single `pandas.DataFrame`: every query's rows by
default, globally sorted when only `order_by` is given, or just the
top-`top_k` queries' rows when both knobs are given — see *Trimming*
below.

### Minimal example

One loop variable, swept over a list of column names:

```python
df = con.loop(
    "SELECT '{c}' AS col, count(DISTINCT {c}) AS n_distinct FROM orders",
    c=["region", "channel", "promo_id", "shipping_method"],
)
```

`{c}` is the loop variable (kwarg `c` is a list), so `loop` runs the
query once per column and returns the combined `pandas.DataFrame`.

### Two ways to sweep multiple variables

**1. Cartesian product — pass multiple loop variables.** Give `loop`
more than one loop variable and it sweeps every combination of them:

```python
df = con.loop(
    "SELECT '{a}' AS dim_a, '{b}' AS dim_b, "
    "count(DISTINCT ({a}, {b})) AS n FROM orders",
    a=DIMS, b=DIMS,
)
```

Trim the product with `where` and `distinct` — e.g. an upper-triangular
pair sweep that skips `a >= b` and mirror-image duplicates:

```python
df = con.loop(
    "SELECT '{a}' AS a, '{b}' AS b, corr({a}, {b}) AS r FROM orders",
    a=NUM_COLS, b=NUM_COLS,
    where=lambda a, b: a < b,
)
```

**2. Explicit list — pass a single loop variable.** When the
combinations aren't a full product or triangle, build the list yourself
in Python and put each combination in **one** placeholder. Substitution
is plain text, so a single value can carry several columns:

```python
GROUPS = [
    "region",                       # 1 column
    "region, channel",              # 2 columns
    "promo_id, ship_mode, region",  # 3 columns (irregular widths)
]
df = con.loop(
    "SELECT '{g}' AS cols, count(DISTINCT ({g})) AS n FROM orders",
    g=GROUPS,
)
```

This runs one query per list entry — no product is formed, so the list
is the search space verbatim.

### Three levers for an efficient sweep

The rest of this section shows **when and how** to reach for each of
duckloop's three efficiency levers. Use them together: materialize
shared work, sweep everything in one batched call, and keep only the
top-k queries you actually want.

#### Materialization — reuse expensive work with `prefix`

When every iteration reads the same expensive intermediate — a big join,
a heavy aggregation — don't let it be recomputed per query. Put it in
`prefix` as a single `WITH name AS (...)` CTE and read `name` in the
template: duckloop materializes it **once** up front and every iteration
reuses the stored result.

```python
df = con.loop(
    "SELECT '{c}' AS col, count(*) FROM enriched WHERE {c} = 0",
    prefix="""
        WITH enriched AS (
            SELECT * FROM web_sales JOIN date_dim USING (d_date_sk)
        )
    """,
    c=NUMERIC_COLS,
)
```

The materialized table is saved in the database, so it persists after
the run and can be reused by later `loop` calls or other connections;
writing it requires a writable connection (`read_only=False`). The CTE
body must be self-contained — no `$name` parameters or `{name}` loop
placeholders inside it.

Note: this auto-materialization happens **only inside `loop(...)`** via
`prefix`. A plain `con.execute("WITH ... SELECT ...")` does NOT cache
anything — its CTE is recomputed on every call. To reuse work across
ordinary queries, materialize it yourself (e.g. `CREATE TEMP TABLE`).

#### Parallelism — sweep everything in one `loop` call

Decide up front the **full** set of queries you want, then pass them all
to a single `loop`. duckloop runs large sweeps in **batches**, so DuckDB
executes the independent queries together as parallel pipelines — fewer
round-trips and far lower latency than firing queries one at a time.
This is automatic; the only thing you must do is **not** fragment the
sweep:

* **Do** think of every query you want to test, then express the whole
  thing as one wide `loop` over all those combinations.
* **Don't** issue queries ad hoc one at a time, or split a sweep across
  many small `loop` calls — each tiny call gives up the batching and the
  parallelism.

#### Trimming — let `loop` rank and keep the top-`k` queries

**Let `loop` do the ranking and trimming — never do it yourself.** When
you only want the best few queries of a sweep, pass `top_k` and
`order_by` to the same `loop` call. Do **not** call `loop` for the full
result and then sort it / take the top rows in Python afterward — that
throws away the speedup. With the knobs set, `loop` ranks the whole
sweep on a cheap 1% sample, then re-runs only the top `~4 x top_k`
candidates against the full table and returns the exact top-`k`.

> **Keep `top_k` far smaller than the sweep — that is what makes `loop` run fast.**
> `loop` still runs `~4 x top_k` queries on the full table, so trimming
> saves work only while `4 x top_k` stays well under the sweep size.

```python
df = con.loop(
    "SELECT '{c}' AS col, count(DISTINCT {c}) AS n FROM orders",
    prefix="orders",                 # the swept table (must match the FROM)
    c=NUMERIC_COLS,                 # ~20K cols -> ~20K queries; 4*top_k=12 << 20K, so trimming pays off
    top_k=3,
    order_by=[("n", "desc")],        # keep the 3 highest-`n` columns
)
```

If you pass `order_by` **without** `top_k`, nothing is trimmed — you get
every row back, globally sorted. If you pass neither, you get the full
unsorted sweep.

**Make each query return exactly one row — otherwise you lose the
speedup.** Trimming can only rank one-row-per-query results (the
aggregate-per-query shape above). If a query returns several rows or
none, `loop` can't rank the sweep and silently runs **every query on the
full table**, untrimmed — full cost, no speedup.

> #### ⚠️ Also: your template must read the table named in `prefix`
>
> Trimming's speedup comes from sampling the table you name in `prefix`.
> Your template's `FROM` must read that **same** name — if it reads
> anything else, the sampling is skipped and every query scans the full
> table, so the loop is just as slow as no trimming at all.
>
> ```python
> # ❌ template reads `orders`, but `prefix` names a different table (`sample`)
> #    -> `orders` is never sampled, so every query is a full scan
> con.loop("... FROM orders ...", prefix="WITH sample AS (SELECT * FROM orders)", ...)
> # ✅ template reads the same name given in `prefix` -> that table is sampled
> con.loop("... FROM orders ...", prefix="orders", ...)
> ```

---

## Using duckloop efficiently

* **Materialize shared work once.** If every iteration reads the same big
  join or aggregation, put it in `prefix` so it is computed once
  and reused — never recomputed per query.

* **Sweep wide in one call.** Plan the full query set up front and pass it
  to a single `loop` so the queries are batched and run in parallel; many
  small `loop` calls give up that benefit.

* **Ask only for the top-`k`.** Pass `top_k` / `order_by` to keep the
  best few queries instead of ranking the full result yourself — and
  keep `top_k` far smaller than the sweep, which is what makes it fast.

* **Trim the sweep up front.** Use `where` / `distinct` to skip
  combinations you don't need, rather than generating them and discarding
  rows from the result afterward.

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

* **No hidden iteration / driver layer.** `loop` packages a recurring SQL
  idiom; it doesn't decide *what* to ask. You compose it into your
  workflow.

---

## Why this exists

The pattern this replaces (paraphrased from a real analysis module) — a
Python loop that builds and runs one query per combination, serially,
over the full table, returning nothing until the whole loop is done:

```python
results = []
for c in cols:
    sql = f"""
        WITH base AS (...)
        SELECT '{c}' AS col, count(*) AS n
        FROM base WHERE {c} IS NULL
    """
    results.append(con.execute(sql).df())   # recomputes `base`, full scan, every iteration
df = pd.concat(results)                      # only available once every query has finished
df = df.sort_values("n", ascending=False).head(3)   # then you rank + slice the top 3 yourself
```

becomes:

```python
df = con.loop(
    "SELECT '{c}' AS col, count(*) AS n FROM base WHERE {c} IS NULL",
    prefix="WITH base AS (...)",
    c=cols,
    top_k=3,
    order_by=[("n", "desc")],   # just the 3 most-NULL columns
)
```

The hand-written version recomputes `base` on every iteration, runs the
queries serially, scans the full table each time, and yields nothing
until the entire loop finishes. `loop` materializes `base` once, batches
the queries to run in parallel, and trims the sweep to the top-k queries
you asked for.
