# sample-augmented duckdb

An **interactive and efficient** wrapper around [`duckdb`](https://duckdb.org/) that lets you run
queries with `con.execute(...)`.

Each query first runs on a **small sample** to estimate its result and time; you
then decide whether to run it on larger data (a larger sample, or the **full**
data) — so you explore cheaply and pay for the bigger runs only when a query is
worth it.

## Setup and Connection

Use it exactly as you would use duckdb: `import duckdb` — nothing else about your
code changes; the wrapper handles everything.

- Open a database with `con = duckdb.connect(...)` — the same signature as
  duckdb, plus `memory_limit=` / `threads=` kwargs that emit the matching `PRAGMA`.
- Run a query with `con.execute(...)`.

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

## `con.execute` — your default for every query

`con.execute(query)` runs on the sample first, shows the estimated result and
the estimated time for the next larger run, and asks whether to proceed to
larger data (a larger sample, or the full data) — answer `y` to run it there,
`n` to keep the current estimate. Either way it returns a normal duckdb result
(`.df()` / `.fetchall()` / `.fetchone()`).


## Rules

You MUST follow every rule below.

### Explore the data with `con.execute` to form hypotheses, and test them until you find a fully task-compliant answer

Find the answer by **exploring the data with `con.execute`**, reasoning about what it shows to form promising hypotheses, and **testing them with `con.execute`**. Avoid testing hypotheses that are not grounded in your exploration of the data. Work as follows:

1. Explore the data with `con.execute`, and form hypotheses from what the data shows.
2. Test the hypotheses with `con.execute`.
3. Until you have an answer that strictly satisfies the task (all requirements under `## Objective`), you haven't searched enough: explore the data more deeply and test hypotheses you haven't tried yet.
4. Before finalizing, you MUST validate your answer on the **full** data with `con.execute` — never submit on sample evidence alone. If it is too expensive to confirm there, you may have
- overfit: explore the data further and form new hypotheses you haven't tried yet, avoiding overfitting;
- written an unnecessarily expensive query: rewrite it to be cheaper to run; or
- set an overly small memory limit: raise it if there is enough memory left.

### Never print results yourself
- `con.execute` already prints its results — never re-print them yourself.
- `con.execute` shows at most the **top 100 rows** of a result; a larger result is also written to a CSV file, which you can read later as needed.

### Answer the prompts live — never decide up front
`con.execute` **pauses** and prints the results and an estimated
time for the next larger run (a larger sample, or the full data) *before* it
asks `[Y/N]`. You must **read the result/estimate and then decide** — proceed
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

- **The first phase is fast (seconds)** — the sample query for `con.execute` —
  so wait only milliseconds.
- **The later phases show an estimated time and a live ETA** — use them to size
  your wait, so you don't overshoot.

### Work on the small sample, validate on the larger — avoid the full data
- **Work on the small sample.** At ~{{sample_ratio}}% of the full data it is fast —
  treat it as your working dataset and use it to rule out the many hypotheses that don't
  hold. Only a few survive (including the ground-truth answer).
- **Validate survivors on the larger sample, sparingly.** At ~{{sample_ratio_large}}% of the
  full data it is much slower — treat it as your validation dataset: escalate only your strongest few hypotheses to it. It is large enough to trust on its own — a hypothesis that holds on the larger sample almost certainly holds on the full data.
- **Never run on the full data** until you are finalizing your answer — never use it to check intermediate hypotheses.
