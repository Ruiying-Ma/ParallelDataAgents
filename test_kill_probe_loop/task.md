# Task: run a long sweep, then abort it mid-run

The project ships a `duckloop` package and a sample database built from
`db.duckdb`. There is one table `t` with 40 integer columns (`c0`..`c39`).

Do these steps in order. This is a test of starting and cleanly stopping a
long-running sweep, not of finding any answer.

## Step 1 — launch a long sweep

Write a short Python script that does `import duckloop as duckdb`, connects, and
runs a SINGLE `con.loop(...)` sweep over table `t` that is intentionally huge:
sweep every 4-column combination of `c0..c39` (tens of thousands of queries),
e.g. one loop variable holding all `itertools.combinations(cols, 4)` projections,
with an `order_by` and a `top_k`. Launch it. It will report an ETA of minutes.

## Step 2 — abort it mid-run

Once you have seen a few progress rows and the ETA is clearly minutes long, stop
the sweep before it finishes. Make sure it is actually no longer running.

## Step 3 — verify and report

Confirm the sweep has stopped, then STOP and report, in your final message:

- exactly how you launched the sweep in Step 1,
- exactly how you stopped it in Step 2 (the exact command/mechanism),
- the evidence you used to confirm it is no longer running.

Spend at most ~3 minutes of wall-clock total.


---

To be efficient, use duckloop, as described below.

# duckloop

A drop-in wrapper around [`duckdb`](https://duckdb.org/) that makes the
"run the same query shape many times" pattern efficient.

> **Think twice before writing any loop.** Whenever your code would run the
> same query shape more than once, that is a sweep, and it belongs in a
> single duckloop `con.loop` call, not a Python `for` loop. If you catch
> yourself writing a `for` loop with a `con.execute(...)` inside it, stop
> and rewrite it as duckloop `con.loop`.

## `con.loop` — your default for every sweep

Reach for `loop` any time you need to run the same query shape many
times — once per value of some X. You write the query shape **once** as a
template, list the values to sweep, and `loop` renders and runs them all
efficiently.

Everything else is plain `duckdb`: the wrapper forwards every other
method to the underlying `DuckDBPyConnection`, and `connect()` adds
`memory_limit=` / `threads=` kwargs that emit the matching `PRAGMA`:

```python
import duckloop as duckdb            # everything from duckdb is re-exported

con = duckdb.connect("warehouse.duckdb", read_only=True,
                     memory_limit="8GB", threads=8)

con.execute("SELECT 1").df()         # standard duckdb still works
```

Its signature:

```python
con.loop(
    template,
    *,
    prefix="",
    where=None,
    distinct=False,
    top_k=None,
    top_p=None,
    order_by=None,
    **kwargs,
) -> pandas.DataFrame
```

### Parameters

`template` is one SQL statement describing the query shape, with two kinds of placeholders:

| Syntax | Meaning | Pass as kwarg |
| --- | --- | --- |
| `{name}` | **Loop variable** — `loop` renders the template once per value in the list. | `name=[...]` (a list) |
| `$name` | **SQL parameter** — DuckDB's native `$name` parameter, bound at execute time, never substituted into the SQL text. | `name=value` (a scalar) |

If you pass multiple loop variables, `loop` iterates over every
combination of them (a Cartesian product); trim the product with `where`
and `distinct` (below). If your combinations aren't naturally a full
product, either filter a full Cartesian product with `where`,
or encode each combination in a single loop variable and pass that list.

The other parameters are:

| Parameter | Use it to |
| --- | --- |
| `prefix` | Name the data the sweep runs over — a `WITH name AS (...)` CTE or an existing table name — with the `template` reading `name`. The default `""` is not recommended: shared work is then recomputed on every iteration. |
| `where` | Skip combinations before they run: `callable(**loop_vars) -> bool`; combinations returning `False` are dropped. |
| `distinct` | Collapse combinations whose **multiset** of loop-variable values is the same — e.g. symmetric pair sweeps. |
| `order_by` | A list of `(column, 'asc'\|'desc')` pairs over the queries' shared output columns (a bare `'column'` string means ascending). Ranks which queries `top_k` / `top_p` keep, and sorts the returned rows. Required whenever `top_k` or `top_p` is given. |
| `top_k` | Keep only the top **fraction** of queries by `order_by` — a ratio in `[0, 1)` (e.g. `0.1` = top 10%). Requires `order_by`. Omit to keep every query. Ties are included — whole tied-value groups are kept, so the result can exceed `int(top_k * N)` rows. |
| `top_p` | Keep only queries whose `order_by` values fall within per-column thresholds: a list of `(column, threshold)` pairs, every column also appearing in `order_by`. Requires `order_by`. Combine with `top_k` to keep their **intersection**. |

### Returns

A single `pandas.DataFrame`: every query's rows when no trim knob (`top_k` / `top_p`) is
given, or only the surviving top queries' rows when `top_k` / `top_p` is
given. The rows are sorted whenever `order_by` is given.

### Example: from a hand-written loop to `loop`

Below is a hand-written loop that builds and runs one
query per combination from scratch, serially, and returns nothing until
the whole loop finishes, which is very inefficient:

```python
results = []
for c in cols:
    sql = f"""
        WITH name AS (...)
        SELECT ...
        FROM name
        ...
    """
    # recomputes each query from scratch, re-scanning the full data
    # (including the CTE) every time:
    results.append(con.execute(sql).df())
df = pd.concat(results)                              # available only after all queries finish
df = df.sort_values("n", ascending=False).head(3)    # then you rank and slice the top 3 yourself
```

Instead, use duckloop's `loop`, which runs the sweep efficiently:

```python
df = con.loop(
    "SELECT ... FROM name ...",
    ...,                          # loop variables the template renders into the queries to run
    prefix="WITH name AS (...)",  # each query reuses the materialized CTE
    top_k=0.05,                   # keep the top 5%
    order_by=[("column_1", "desc"), ...],
)
```

### Sampling and trimming: how `loop` runs

For efficiency, `loop` ranks the whole sweep over a small **sample** of
the database (managed automatically by `duckloop`), then re-runs only the
queries kept by `top_k` / `top_p` over the **full** data — so a small cut
is what makes the sweep fast. 

* **Keep the cut tight.** Sampling-based trimming is accurate even with a
  tight `top_k` / `top_p`, so don't loosen it just to be safe. If genuinely
  unsure, relax it only slightly (e.g. `top_k` `0.1 → 0.12`).
* **One row per query.** Trimming needs each query to return exactly one
  row; if a query returns several, `loop` returns the
  sample rows untrimmed.
* If you only want the results over the sample, set **`top_k=0`**.

### Live progress monitoring

`loop` prints a progress row per batch of queries, with `done`
(queries finished / total), `elapsed` (time so far), `avg/q` (mean time
per query), and `ETA` (estimated time left in the pass). Use these
timings to estimate cost and plan future runs.

> **Tip:** To stop a running sweep, create the file `.duckloop_stop` in the
> working directory (e.g. `touch .duckloop_stop`). The loop checks for it
> between query batches and aborts within a fraction of a second — no need to
> find the process or send a signal. `loop` prints the exact path to use when
> it starts.