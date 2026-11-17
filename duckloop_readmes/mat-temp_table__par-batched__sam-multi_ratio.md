# duckloop

A drop-in wrapper around [`duckdb`](https://duckdb.org/) for the
"run the same query shape many times" pattern. Whenever you would otherwise write a
Python loop that builds SQL strings and calls `con.execute` once per
combination, call **`con.loop`** instead: describe the sweep once and
duckloop runs the whole thing for you, with four efficiency levers built
in.

**Four levers to make a large sweep cheap — reach for them, not a hand-written loop:**

* **Materialization** — compute a shared subquery (a big join, a heavy aggregation) **once** and have every iteration reuse it, instead of recomputing it per query. (Only inside `loop`; plain `con.execute` does not auto-materialize.)
* **Parallelism** — hand the *entire* set of queries to a single `loop` call so DuckDB runs them together as parallel batches, instead of one-at-a-time round-trips.
* **Sampling** — run the sweep on a small fraction of the data first for a fast, approximate answer, long before a full scan would finish.
* **Streaming** — each result is returned and printed the instant it is computed, with live progress and ETA, so you can act on early results (and stop the sweep) without waiting for it to finish.

The one method you call is **`con.loop`**:

| Method | What it does |
| --- | --- |
| `con.loop(template, ...)` | Render `template` once per element of a list / cartesian product, execute the rendered SELECTs at increasing sampling fractions, and stream `(ratio, df)` result slices back as a generator. |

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
list the values to sweep, and `loop` renders, batches, samples, and
streams the results back — no per-query string-building, batching, or
result-stitching on your side.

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
| `prefix` | Name the data the sweep runs over — a `WITH name AS (...)` CTE or an existing table name — so it is materialized once and sampled, with the template reading `name` (see *Materialization* and *Sampling* below). |
| `where` | Skip combinations before they run: `callable(**loop_vars) -> bool`; combos returning `False` are dropped. |
| `distinct` | Collapse combinations whose **multiset** of loop-variable values is the same — e.g. symmetric pair sweeps. |

**Returns** a generator that streams `(ratio, df)` result slices as the
sweep runs — see *Streaming* below.

### Minimal example

One loop variable, swept over a list of column names:

```python
for ratio, df in con.loop(
    "SELECT '{c}' AS col, count(DISTINCT {c}) AS n_distinct FROM orders",
    c=["region", "channel", "promo_id", "shipping_method"],
):
    ...        # each (ratio, df) is one result slice
```

`{c}` is the loop variable (kwarg `c` is a list), so `loop` runs the
query once per column and streams a `(ratio, df)` slice as each result
is ready.

### Two ways to sweep multiple variables

**1. Cartesian product — pass multiple loop variables.** Give `loop`
more than one loop variable and it sweeps every combination of them:

```python
for ratio, df in con.loop(
    "SELECT '{a}' AS dim_a, '{b}' AS dim_b, "
    "count(DISTINCT ({a}, {b})) AS n FROM orders",
    a=DIMS, b=DIMS,
):
    ...        # each (ratio, df) is one result slice
```

Trim the product with `where` and `distinct` — e.g. an upper-triangular
pair sweep that skips `a >= b` and mirror-image duplicates:

```python
for ratio, df in con.loop(
    "SELECT '{a}' AS a, '{b}' AS b, corr({a}, {b}) AS r FROM orders",
    a=NUM_COLS, b=NUM_COLS,
    where=lambda a, b: a < b,
):
    ...        # each (ratio, df) is one result slice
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
for ratio, df in con.loop(
    "SELECT '{g}' AS cols, count(DISTINCT ({g})) AS n FROM orders",
    g=GROUPS,
):
    ...        # each (ratio, df) is one result slice
```

This runs one query per list entry — no product is formed, so the list
is the search space verbatim.

### Four levers for an efficient sweep

The rest of this section shows **when and how** to reach for each of
duckloop's four efficiency levers. Use them together: materialize shared
work, sweep everything in one batched call, sample first, and stream the
results so you can stop as soon as you have your answer.

#### Materialization — reuse expensive work with `prefix`

When every iteration reads the same expensive intermediate — a big join,
a heavy aggregation — don't let it be recomputed per query. Put it in
`prefix` as a single `WITH name AS (...)` CTE and read `name` in the
template: duckloop materializes it **once** up front and every iteration
reuses the stored result.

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

The materialized table is a TEMP table that lives for the rest of the
connection, so other `loop` calls in the same session reuse it too (and
a read-only connection is enough). The CTE body must be self-contained —
no `$name` parameters or `{name}` loop placeholders inside it.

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

#### Sampling — get a cheap approximate answer first

`loop` runs the sweep at **increasing sampling fractions**: a cheap
small-sample pass first (`ratio=0.1` ≈ 10% of the data), then the full
table (`ratio=1.0`). The small-sample slices arrive first, so you get an
approximate answer long before a full scan would finish. For many
tasks — pruning candidates, checking whether something violates a rule,
spotting an obvious winner — the sample answer is already decisive, and
you can stop before the full pass ever runs (see *Streaming* below).

Sampling is **wired through `prefix`**: `loop` samples the data named by
`prefix` (the CTE, or the existing table), and your template gets the
speedup **only because it reads that name**. Your base table is never
modified, and the per-ratio sample tables are created as TEMP tables, so
sampling adds no permanent state — a table-name `prefix` can be swept on a
**read-only** connection.

> #### ⚠️ Critical: the `prefix` name must appear in your template's `FROM`
>
> If the template reads some *other* table than the one named in `prefix`,
> sampling is a silent no-op — and you still pay for both passes, so the
> whole sweep runs twice for nothing. The common trap: you already
> materialized your big table, so you read it directly and pass a throwaway
> `prefix`.
>
> ```python
> # ❌ sampling is a NO-OP — `prefix` names a dummy CTE nothing reads,
> #    so every "0.1" pass is actually a full scan.
> con.loop("... FROM enriched GROUP BY {g}", prefix="WITH base AS (SELECT 1)", g=GROUPS)
>
> # ✅ name the swept table in `prefix`; the template reads that same name.
> con.loop("... FROM enriched GROUP BY {g}", prefix="enriched", g=GROUPS)
> ```
>
> Quick check: if your `ratio=0.1` slice has the same row counts / totals
> as `ratio=1.0`, sampling isn't happening.

#### Streaming — read results, and stop, as they arrive

`loop` returns a **generator**: it yields `(ratio, df)` the instant each
slice is computed and **prints it too**, so you watch progress without
writing any logging. `ratio` is the sampling fraction of that slice
(small samples first, full table last); each `df` is one slice (one per
query, grouped into batches when batching is on). You never wait for the
whole sweep — you act on results as they land.

Between slices, `loop` prints **progress estimates** to stdout: each
pass logs when it starts and finishes, and a heartbeat roughly every 15s
reports how many queries are done and remaining, the average time per
query so far, and the **estimated time left** for the pass. The
heartbeat is on a wall-clock timer, so it keeps ticking even while one
slow query is still running.

A running sweep is **never a reason to go idle** — the stream and the
printed progress exist so you stay productive while it runs:

* **Never idle — work or watch.** Either push other work forward in
  parallel, or keep watching the streamed slices: they carry real signal
  (an early violation, a lone survivor, a result so off it means the sweep
  is set up wrong) that a bare "done" never would. Pace your check-backs
  with the printed ETA, but keep checking.

* **Decide when to stop.** Each result is available the moment it's
  computed (cheap sample pass first), so inspect slices as they land and
  end the sweep as soon as it's decisive — rather than running every
  remaining query to completion. Where the rule is encodable ("stop at
  the first survivor"), put it in the loop so it fires automatically.

**Caveat — don't hide the live stream.** duckloop flushes every slice and
progress line as it is produced, so it reaches you live even when the
sweep runs in the background or its output is captured to a file. Keep
that stream visible: read the output as it flows, and don't route it
through anything that withholds or buffers it until the sweep has already
finished (e.g. don't pipe through `tail` / `grep`; run your own scripts
with `python -u`).

---

## Using duckloop efficiently

* **Materialize shared work once.** If every iteration reads the same big
  join or aggregation, put it in `prefix` so it is computed once
  and reused — never recomputed per query.

* **Sweep wide in one call.** Plan the full query set up front and pass it
  to a single `loop` so the queries are batched and run in parallel; many
  small `loop` calls give up that benefit.

* **Sample first, stop early.** The sample pass gives you results long
  before a full scan would finish. Act on it as soon as it's decisive,
  instead of waiting for `ratio=1.0`.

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

The hand-written version recomputes `base` on every iteration, runs the
queries serially, scans the full table each time, and yields nothing
until the entire loop finishes. `loop` materializes `base` once, batches
the queries to run in parallel, samples first for a cheap early read,
and streams each result the moment it's ready.
