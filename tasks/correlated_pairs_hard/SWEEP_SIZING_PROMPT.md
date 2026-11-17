# Task: Identify every SWEEP step in a correlated_pairs trace and its size (num_swept)

You are given an **agent conversation trace** (`raw_trace.html`) from a
`correlated_pairs` trial — an agent searching a DuckDB database for the most
correlated pair of columns. Your job is to produce, for **every step**:

1. **is it a SWEEP?** (a step that evaluates Pearson correlations for candidate
   column-pairs), and
2. if so, **`num_swept`** = how many candidate pairs that step evaluated — **or**
   mark it **`crashed`** if the run died before producing results.

Maintain your answers in a **ledger file you write and edit as you go** (see §5)
so you never lose work or recompute. Process steps one at a time, writing each
result to the ledger immediately.

---

## 0. Setup & tools (reuse what exists; do not reinvent)

- Understand the trace from `raw_trace.html` (a rendered, human-readable view of
  the run). The raw `raw_trace.jsonl` sits beside it and is the source for
  programmatic code reconstruction (see §4 rule F).
- Some sweeps' sizes rely on the data instance. For different database scale factors (sf), you can use sf1 database to estimate for the larger scale factors. **Build the sf1 database ONCE** to reuse for all schema-dependent counts. The
  schema is **identical across scale factors** — only row counts differ — so sf1
  (≈300 MB, builds in ~15 s) gives the same candidate columns as sf10/sf100, and you can use sf1's row counts to estimate the counts in sf10 and sf100:
  ```python
  import importlib.util; from pathlib import Path
  spec=importlib.util.spec_from_file_location("cprun","tasks/correlated_pairs/run.py")
  m=importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
  m.setup(Path("/tmp/cp_sf1"), mode="vanilla", sf="1", vanilla_prompt="cmpr_eff")
  # -> /tmp/cp_sf1/db.duckdb  (de-identified schema: product, pos_transaction, ...)
  ```
- Determine the trial's **scale factor** (from the trial dir name, e.g. `…_sf100_…`)
  and its **project dir** (`/home/<user>/paragent_projects/<project>/`, found from
  the `file_path`s of `Write`/`Edit` tool calls in the trace) — you'll need both.

---

## 1. Trace structure

Understand the `raw_trace.html` structure.

---

## 2. What is a SWEEP?

A step is a **sweep** iff it **obtains a Pearson correlation for one or more
candidate column-pairs** — by **computing** it now, **launching** a background
computation of it, or **loading** previously-saved correlation results. The
defining act is `corr(...)`/Pearson over *candidate columns* (the columns being
tested as the answer), regardless of count. (Retrieving/polling a background job is
**not** itself a sweep — see the note below.)

- **A sweep regardless of size**: a 2000-pair programmatic loop AND a single
  hand-coded `corr(a, b)` hypothesis check are **both** sweeps. "Ad-hoc / only a
  few pairs" does **not** demote it — if it computes correlations between candidate
  columns, it is a sweep.
- **NOT a sweep** (do not assign `num_swept`):
  - **Descriptive data exploration** — listing tables/columns/types, row counts,
    `COUNT(DISTINCT)`, MIN/MAX/AVG/STDDEV/MEDIAN, value samples, coverage/overlap,
    null counts. No `corr()` over candidate columns.
  - **Writing/editing** the discovery script; `ToolSearch`; task-tracker calls;
    the final textual answer.
  - **Status-only polling** — a `TaskOutput`/`BashOutput` that returns
    `<status>running</status>` / `timeout` with **no** results yet.
- A correlation between two columns is **never** "data exploration" — it's a sweep.

> The same underlying sweep can span multiple steps: the **launch** and the
> later polling and result retrieval. Treat them as one sweep (only the launch step is the sweep, all follow-up steps are polling).

---

## 3. `num_swept` vs. how many results the tool prints

- **`num_swept`** = the **total** number of candidate pairs the step **evaluated**
  (the length of the full candidate list). **This is what you report.**
- Some code **explicitly prints only some** results — the `k` in `top_k`,
  `ORDER BY … LIMIT k`, `head(k)`, `nlargest(k)`. The printed count **equals**
  `num_swept` only when the code prints *every* candidate it evaluated; in that case
  you may use it to validate `num_swept`. Otherwise the printed count is just a
  ranked subset, and you must obtain `num_swept` another way (§4).

---

## 4. Decision procedure for a sweep step's `num_swept`

Apply in order; stop at the first that yields a definite answer. Always record
which rule you used (the `method`) and a one-line `basis`.

**(A) Crashed?** If the tool output contains a **Python `Traceback`** (or an error
that aborted the run **before** any correlations were produced), set
`status="crashed"`, `num_swept=null`. **Critical:** a command piped through
`… 2>&1 | tail` (or `| head`) exits 0 even when Python crashed, so **detect
crashes from the `Traceback`/error text, not the exit code.**

**(B) Per-candidate error lines.** If the output has one `ERROR for <name>: …`
line **per attempted candidate** but the loop completed, it did **not** crash —
each error line is an attempted candidate. `num_swept` = (printed correlations) +
(distinct `ERROR for …` candidate names).

**(C) Explicit total in the output.** If the output states the total, use it —
e.g. `"[same_table] 70 pairs evaluated"`, `"produced 70 pairs"`,
`"N candidates evaluated"`. `num_swept = N`. (This is independent of how many rows
it then prints.)

**(D) Full (non-top-k) printed table.** If the output prints the correlations for
**all** candidates (no `Top N` / `top_k` / `by |correlation|` ranking header),
`num_swept` = the count of printed Pearson values. Count every float with
**|value| ≤ 1**, **including scientific notation** (`-4.1e-05`); **exclude** the
sample-size / row-count cells (`n`, `count`, values `> 1`) and `NaN`. For *wide*
tables (a header row of pair names + one value row), count `pair-columns × sections`.

**(E) Background launch.** This launch step is the sweep, but its own output has no
results — it is just
`"Command running in background with ID <id>. Output is being written to <PATH>"`.
Recover the results (to count this launch step's `num_swept`) from **`<PATH>`** (the
`<id>.output` file — often still on disk under `/tmp/...`), **or** from the later
step that retrieves it (a `TaskOutput` with `<status>completed</status>`, or a
`Read`/`cat` of `<PATH>`). Then apply (A)–(D)/(F) to **that** retrieved output. If
the job was **never retrieved and the file is gone**, fall back to (F); if nothing
ran at all, `num_swept=0` with a note.

**(F) Top-k / schema-dependent → reconstruct the code and count candidates at sf1.**
When the printed output is only a ranked subset (or the total depends on a runtime
schema query like `candidate_columns(con)`), get the **exact** total by running the
sweep's own candidate enumeration against **sf1** (fast — 100× less data):
  1. **Reconstruct the exact code at this step.** For `python X.py …`, rebuild the
     file's source *as of this step* by replaying every `Write` (full content) then
     applying each `Edit` (`old`→`new`, `replace_all`-aware) on that path in trace
     order, up to this step — the `reconstruct_file` helper in `parse_steps.py` does
     exactly this from `raw_trace.jsonl`. For inline
     `python -c "…"` / heredoc, the code is in the command itself; if it imports a
     locally-written module, reconstruct that too. **Use the version as of THIS
     step** — the script evolves, and a bug present now may be fixed in a later step
     (e.g. a sweep that crashes at step 82 with a wrong table alias runs fine at 84).
  2. **Import it, point it at the sf1 db, and run only the candidate enumeration.**
     The sweep functions typically `return list[dict]` with **one entry per
     candidate**, so `len(result)` = `num_swept`. Honor each function's signature
     (some take `(con)`, some `(con, schema)`, some need a `cols=` candidate list
     built via the script's own `load_schema`/`candidate_columns`; some use a
     module-global `con` you must monkeypatch to the sf1 db). Suppress its stdout;
     you only need the length.
  3. **If you can't call the function cleanly, run its `main()` at sf1 with a huge
     `top_k`** (e.g. `--top 100000000`) so it prints **every** candidate, then count
     correlations as in (D). For an `--all`/default run, `num_swept` = the **sum**
     over all sub-sweeps that run (e.g. within + cross + dim_agg + …).
  4. **Cross-check** against any partial signal in the trace (an explicit total, the
     printed top-k size, the combinatorial formula). They should be consistent.
  - **Combinatorial shortcut (no execution):** if the code's candidate sets are
    fixed/derivable, compute directly, e.g. `Σ_table C(n_t, 2)` for within-table, or
    `Σ over (dim,fact) join-paths of n_dim_cols × (1 + n_aggs × n_fact_cols)` for a
    dim-vs-fact-aggregation sweep, using the per-table candidate-column counts from
    sf1. Validate it equals the run when in doubt.

**(G) View/verify-final-SQL steps.** A step that just **prints or executes the final
`correlated_pairs.sql`** (the deliverable) is a sweep over the final candidate set:
`num_swept` = the number of `corr(...)` pairs in that SQL (read the trial's
`correlated_pairs.sql`) — usually 1, sometimes a few validation correlations.

**Scale-factor threshold caveat (for F).** `num_swept` is schema-driven and thus
SF-invariant, **except** filters like "tables/grains with ≥ 10,000 distinct
entities". A table/grain that clears 10k at the trial's SF may not at sf1 (row
counts ≈ base × SF). Check membership at the trial's SF: scale sf1 row/distinct-key
counts by ~SF, and include/exclude grains accordingly. (For the big dim tables —
product, client_location, client_profile — this threshold is met even at sf1, so no
adjustment is needed there.)

---

## 5. The ledger file (write & edit continuously)

Create `sweep_sizes.json` in the trial directory at the start and **update it after
every step you decide** — never hold results only in memory, so an interruption
loses nothing and you never recompute a step you've already done. Structure:

```json
{
  "trial": "<trial dir name>",
  "sf": 100,
  "sf1_db": "/tmp/cp_sf1/db.duckdb",
  "project_dir": "/home/.../paragent_projects/<project>",
  "steps": [
    {
      "index": 10,
      "is_sweep": true,
      "status": "ok",              // "ok" | "crashed"
      "num_swept": 410,
      "num_printed": 30,           // optional, if known
      "method": "F-run-sf1",       // which rule from §4 (A–G) you used
      "basis": "ran grain_sweep() at sf1 -> len=410; matches output's '410 variants'",
      "command": "python correlation_discovery.py --grain --rank …"
    },
    { "index": 11, "is_sweep": false, "basis": "data exploration: COUNT(DISTINCT) only" }
  ]
}
```

Before finishing, re-scan: every step appears exactly once;
every `is_sweep:true` has either an integer `num_swept` or `status:"crashed"`.

---

## 6. Workflow

1. Understand `raw_trace.html`; read the trial name (SF) and find
   the project dir from `Write`/`Edit` paths. Build the sf1 db once.
2. Initialize `sweep_sizes.json`.
3. For each step in order: decide sweep-or-not (§2). If not a sweep, write a short
   `is_sweep:false` entry and move on. If a sweep, run the §4 decision procedure,
   then **write/update its ledger entry immediately**.
4. Reuse work: identical sweeps (same script+flag, or a launch and its retrieval)
   share a `num_swept` — compute once, reference it.
5. Final consistency pass (§5).

## 7. Hard constraints

- **Never rerun a full sweep at the trial's SF** (slow). Use **sf1**, and run only
  the candidate **enumeration** (or `main` with a huge `top_k`) — never the slow
  full-data correlation loop at scale.
- Counts must be **exact where determinable** (rules C/D/F-run). Only when a run
  crashed (A) is `num_swept` null; only when a launched job was never retrieved and
  left no file (E) may it be 0/estimated — always note which in `basis`.
