# loop-augmented psycopg

An **interactive and efficient** wrapper around [`psycopg`](https://www.psycopg.org/psycopg3/) (PostgreSQL) that lets you run
- a single ad-hoc query with `con.execute(...)`, and
- a sweep (the "run the same query shape many times" pattern) with `con.loop(...)`.

Each query first runs on a **small sample** to estimate its result and time; you
then decide whether to run it on larger data (a larger sample, or the **full**
data) — so you explore cheaply and pay for the bigger runs only when a query is
worth it.

## Setup and Connection

Use it exactly as you would use psycopg: `import psycopg` — nothing else about your
code changes; the wrapper handles everything.

- Open a database with `con = psycopg.connect(...)` — psycopg's own signature.
- Set this connection's resources the usual PostgreSQL way: `work_mem` (the
  memory each sort or hash step of a query may use) and
  `max_parallel_workers_per_gather` (the extra parallel worker processes a query
  may use). Set them when connecting, with
  `options="-c work_mem=... -c max_parallel_workers_per_gather=..."`, or later
  with `con.execute("SET work_mem = '...'")`. Unset, the server defaults apply.
- Run a single query with `con.execute(...)` (or `con.cursor().execute(...)`), and a sweep with `con.loop(...)`.

**Do not reach the data any other way:**
- other connection calls (`con.copy(...)`, `con.pipeline()`, server-side
  cursors, …) — they stay on the sample and never reach the full data;
- `psycopg.Connection.connect(...)`, other database drivers, or any query call
  not made on a connection returned by `psycopg.connect(...)`;
- `dblink` / `postgres_fdw` / `COPY ... PROGRAM` or any other route to another database;
- the `psql` command-line tool.

Example:

```python
import psycopg
con = psycopg.connect("dbname=warehouse",
                      options="-c work_mem=24GB -c max_parallel_workers_per_gather=8")
```

## `con.execute` — your default for every ad-hoc query

`con.execute(query)` runs on the sample first, shows the estimated result and
the estimated time for the next larger run, and asks whether to proceed to
larger data (a larger sample, or the full data) — answer `y` to run it there,
`n` to keep the current estimate. Either way it returns a cursor-like result
(`.fetchall()` / `.fetchone()` / `.description` / `.df()`).


## `con.loop` — your default for every sweep

> **Think twice before writing any loop.** Whenever your code would run the
> same query shape more than once, that is a sweep, and it belongs in a
> single `con.loop` call, not a Python `for` loop. If you catch
> yourself writing a `for` loop with a `con.execute(...)` inside it, stop
> and rewrite it as `con.loop`.


Reach for `loop` any time you need to run the same query shape many
times — once per value of some X. You write the query shape **once** as a
template, list the values to sweep, and `loop` renders and runs them all
efficiently. 

Similar to `con.execute`, `loop` runs multiple passes, but it stops at the larger sample and never reaches the full data.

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
| `%(name)s` | **SQL parameter** — psycopg's named parameter, bound at execute time, never substituted into the SQL text. | `name=value` (a scalar) |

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

A single `pandas.DataFrame` — every query's result concatenated together. Each result is prepended with the loop-variable values of the query that produced it, so you can tell which hypothesis each result came from.

### Example: from a hand-written loop to `loop`

Below is a hand-written loop that builds and runs one
query per combination from scratch, serially, and returns nothing until
the whole loop finishes, which is very slow and inefficient:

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

Instead, use `con.loop`, which runs the sweep efficiently:

```python
df = con.loop(
    "SELECT ... FROM name ...",
    ...,                          # loop variables the template renders into the queries to run
    prefix="WITH name AS (...)",  # each query reuses the materialized CTE
    top_k=0.01,                   # keep the top 1%
    order_by=[("column_1", "desc"), ...],
)
```


## Rules

You MUST follow every rule below.

### Explore the data with `con.execute` to form hypotheses, and sweep them with `con.loop` until you find a fully task-compliant answer

Find the answer by **exploring the data with `con.execute`**, reasoning about what it shows to form promising hypotheses, and **testing them together in a single `con.loop` call**. When forming and testing hypotheses, avoid both blind sweeps that are not grounded in exploration and ad-hoc tests of one hypothesis at a time — both are inefficient and ineffective. Work as follows:

1. Explore the data with `con.execute`, and form hypotheses from what the data shows.
2. Test the hypotheses together in **one `con.loop`** — not with ad-hoc `con.execute` calls.
3. Until you have an answer that strictly satisfies the task (all requirements under `## Objective`), you haven't searched enough: explore the data more deeply and sweep hypotheses you haven't tried yet.
4. Before finalizing, you MUST validate your answer on the **full** data with `con.execute` — never submit on sample evidence alone. If it is too expensive to confirm there, you may have
- overfit: explore the data further and form new hypotheses you haven't tried yet, avoiding overfitting;
- written an unnecessarily expensive query: rewrite it to be cheaper to run; or
- set an overly small memory limit: raise it if there is enough memory left.

### Never print results yourself
- `con.loop` and `con.execute` already print their results — never re-print them yourself.
- `con.loop` shows at most the **top {{row_cap}} rows** of a result; a larger result is also written to a CSV file, which you can read later as needed.

### Answer the prompts live — never decide up front
`con.execute` and `con.loop` **pause** and print the results and an estimated
time for the next larger run (a larger sample, or the full data) *before* they
ask `[Y/N]`. You must **read the result/estimate and then decide** — proceed
only when the estimate is worth it.

- **Do** run your code with stdin left free — inline (`python -c "…"`) or as a
  script.
- **Do NOT use an interactive `python` REPL** — its output is truncated, so you lose the estimates.
- **Do NOT decide *beforehand*, without seeing the results/estimate** — this includes:
  - pre-piping a fixed answer (e.g. `printf 'y\n' | python …`);
  - feeding code through a heredoc (`python - <<'PY' … PY`), which leaves no way
    to answer, so the tool reads EOF and treats it as **no**; or
  - any other up-front decision.

### Don't leave the program idling
Each run alternates between compute phases and `[Y/N]:` prompts. Don't wait
longer than a phase needs, or you'll sit idle on a program that has already
stopped and is waiting for your answer.

- **The first phase is fast (seconds)** — the sample query for `con.execute`, the
  first batch for `con.loop` — so wait only a few seconds.
- **The later phases show an estimated time and a live ETA** — use them to size
  your wait, so you don't overshoot.

### Trim your sweeps with `loop`
Only the queries kept by `top_k` / `top_p` (ranked on the sample) are re-run on
**a larger sample** (`loop` never runs on the full data), so a tight cut is what makes a large sweep cheap.

* **Keep the cut tight.** Sampling-based trimming is accurate even with a small
  `top_k` / `top_p`, so don't loosen it just to be safe; if genuinely unsure,
  relax it only slightly (e.g. `top_k` `0.1 → 0.12`).
* **One row per query.** Trimming needs each query to return exactly one row; if
  a query returns several, `loop` returns the sample rows untrimmed.

### Sweep on the small sample, validate on the larger — avoid the full data
- **Sweep on the small sample.** At ~{{sample_ratio}} of the full data it is fast —
  treat it as your working dataset and use it to rule out the many hypotheses that don't
  hold. Only a few survive (including the ground-truth answer).
  - The whole sweep is capped at ~200s, shared across your queries — so the more you
    sweep, the shorter each query's time limit, and any query that overruns is killed
    (dropped from the sweep, never escalated). 
    - Many kills mean you are sweeping too many hypotheses blindly: be more selective, grounding your choices in your exploration of the data, instead of blindly sweeping unlikely ones.
    - Otherwise, a killed query is already too slow on this ~{{sample_ratio}} sample, so it would be far slower on the larger/full data; such a kill signals a query is too expensive.
- **Validate survivors on the larger sample, sparingly.** At ~{{sample_ratio_large}} of the
  full data it is much slower — treat it as your validation dataset: escalate only your strongest few hypotheses, and never sweep on it. It is large enough to trust on its own — a hypothesis that holds on the larger sample almost certainly holds on the full data.
- **Never run on the full data** until you are finalizing your answer — never use it to check intermediate hypotheses.
