# loop-augmented duckdb

An **interactive and efficient** wrapper around [`duckdb`](https://duckdb.org/) that lets you run
- a single ad-hoc query with `con.execute(...)`, and
- a sweep (the "run the same query shape many times" pattern) with `con.loop(...)`.

Each query first runs on a **small sample** to estimate its result and time; you
then decide whether to run it on larger data (a larger sample, or the **full**
data) — so you explore cheaply and pay for the bigger runs only when a query is
worth it.

## Setup and Connection

Use it exactly as you would use duckdb: `import duckdb` — nothing else about your
code changes; the wrapper handles everything.

- Open a database with `con = duckdb.connect(...)` — the same signature as
  duckdb, plus `memory_limit=` / `threads=` kwargs that emit the matching `PRAGMA`.
- Run a single query with `con.execute(...)`, and a sweep with `con.loop(...)`.

**Do not reach the data any other way:**
- other connection calls (`con.sql(...)`, `con.fetchall()`, …) — they stay on
  the sample and never reach the full data;
- module-level `duckdb.sql(...)`, `duckdb.execute(...)`, `duckdb.query(...)`, or
  any query call not made on a connection returned by `duckdb.connect(...)`;
- `ATTACH` to a database file (on any connection or the module-level default);
- the `duckdb` command-line tool.

Example:

```python
import duckdb
con = duckdb.connect("warehouse.duckdb", read_only=True,
                     memory_limit="24GB", threads=8)
```

## `con.execute` — your default for every ad-hoc query

`con.execute(query)` runs on the sample first, shows the estimated result and
the estimated time for the next larger run, and asks whether to proceed to
larger data (a larger sample, or the full data) — answer `y` to run it there,
or `n` to keep the current estimate. Either way, it returns a normal duckdb result
(`.df()` / `.fetchall()` / `.fetchone()`).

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

Like `con.execute`, `loop` runs multiple passes, but it stops at the larger
sample and never reaches the full data.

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
| `{name}` | **Loop variable** — a list of values to substitute. With one loop variable, `loop` runs one query per value; with several, one query per **combination** of their values (see below). Use plain `{name}` only. | `name=[...]` (a list) |
| `$name` | **SQL parameter** — DuckDB's native `$name` parameter, bound at execute time, never substituted into the SQL text. | `name=value` (a scalar) |

#### Several loop variables: every combination, NOT paired by position

With several loop variables, `loop` runs every combination of their values — a
Cartesian product (`itertools.product`, not `zip`) — so the number of queries is
the **product** of the list lengths. Trim the product with `where` and `distinct`
(below), or, if your combinations are not naturally a product, put each
combination in a single loop variable and pass that one list (see the examples).

#### Other parameters

| Parameter | Use it to |
| --- | --- |
| `prefix` | Name the data the sweep runs over — a `WITH name AS (...)` CTE or an existing table name — with the `template` reading `name`. The default `""` is not recommended: shared work is then recomputed on every iteration. |
| `where` | Skip combinations before they run: `callable(**loop_vars) -> bool`; combinations returning `False` are dropped. |
| `distinct` | Collapse combinations whose **multiset** of loop-variable values is the same — e.g. symmetric pair sweeps. |
| `order_by` | A list of `(column, 'asc'\|'desc')` pairs over the queries' shared output columns (a bare `'column'` string means ascending). Ranks which queries `top_k` / `top_p` keep, and sorts the returned rows. Required whenever `top_k` or `top_p` is given. |
| `top_k` | Keep only the top **fraction** of queries by `order_by` — a ratio in `[0, 1)` (e.g. `0.1` = top 10%). Requires `order_by`. Omit it to keep every query. Ties are included — whole tied-value groups are kept, so the result can exceed `int(top_k * N)` rows. |
| `top_p` | Keep only queries whose `order_by` values fall within per-column thresholds: a list of `(column, threshold)` pairs, every column also appearing in `order_by`. Requires `order_by`. Combine it with `top_k` to keep their **intersection**. |

### Returns

A single `pandas.DataFrame` — every query's result concatenated together. Each result is prepended with the loop-variable values of the query that produced it, so you can tell which hypothesis each result came from.

### Example: from a hand-written loop to `loop`

Say each candidate is a (table, column) pair, where the column belongs to *its own* table.
A hand-written loop runs one query per candidate from scratch, serially, and
returns nothing until the whole loop finishes — very slow and inefficient:

```python
pairs = [("table_a", "a_col"), ("table_b", "b_col"), ("table_c", "c_col")]
results = []
for t, c in pairs:
    results.append(con.execute(f"SELECT count(DISTINCT {c}) AS n FROM {t}").df())
df = pd.concat(results)                            # available only after all queries finish
df = df.sort_values("n", ascending=False).head(1)  # then you rank and slice the top yourself
```

Instead, use one `con.loop`. Keep in mind that several loop variables form a
product — `a=[1, 2, 3], b=["x", "y"]` renders 3 × 2 = 6 queries — so do NOT pass
one list per field of such pairs (100 tuples with 5 fields would become
100⁵ = 10¹⁰ mostly invalid queries):

```python
# WRONG — intends 3 (table, column) pairs but renders 3 × 3 = 9 queries,
# e.g. table_a with b_col:
con.loop("SELECT count(DISTINCT {col}) AS n FROM {t}",
         t=["table_a", "table_b", "table_c"], col=["a_col", "b_col", "c_col"])

# RIGHT — ONE loop variable holding each candidate's complete SQL (3 queries):
df = con.loop(
    "{q}",
    q=[f"SELECT count(DISTINCT {c}) AS n FROM {t}" for t, c in pairs],
    top_k=0.34,                   # keep the top third
    order_by=[("n", "desc")],     # ranked for you; no manual sort / slice
)

# ALSO RIGHT — the product trimmed with `where` (keeps the 3 matching pairs):
df = con.loop(
    "SELECT count(DISTINCT {col}) AS n FROM {t}",
    t=[t for t, _ in pairs], col=[c for _, c in pairs],
    where=lambda t, col: (t, col) in pairs,
    top_k=0.34, order_by=[("n", "desc")],
)
```

When the queries share expensive work (e.g. the same CTE), pass it as `prefix`
so it is materialized once and reused by every query.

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
- `con.loop` shows at most the **top 100 rows** of a result; a larger result is also written to a CSV file, which you can read later as needed.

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
- **Sweep on the small sample.** At ~{{sample_ratio}}% of the full data it is fast —
  treat it as your working dataset and use it to rule out the many hypotheses that don't
  hold. Only a few survive (including the ground-truth answer).
  - The whole sweep is capped at ~200s, shared across your queries — so the more you
    sweep, the shorter each query's time limit, and any query that overruns is killed
    (dropped from the sweep, never escalated). 
    - Many kills mean you are sweeping too many hypotheses blindly: be more selective, grounding your choices in your exploration of the data, instead of blindly sweeping unlikely ones.
    - Otherwise, a killed query is already too slow on this ~{{sample_ratio}}% sample, so it would be far slower on the larger/full data; such a kill signals a query is too expensive.
- **Validate survivors on the larger sample, sparingly.** At ~{{sample_ratio_large}}% of the
  full data it is much slower — treat it as your validation dataset: escalate only your strongest few hypotheses, and never sweep on it. It is large enough to trust on its own — a hypothesis that holds on the larger sample almost certainly holds on the full data.
- **Never run on the full data** until you are finalizing your answer — never use it to check intermediate hypotheses.
