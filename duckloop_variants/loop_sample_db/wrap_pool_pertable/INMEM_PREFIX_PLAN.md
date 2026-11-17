# Handoff: in-memory prefix for `wrap_pool_pertable` (approved 2026-09-02)

**Status:** design approved. Not yet implemented. This file is a self-contained spec so
another engineer can implement it without re-deriving the context.

**One-line goal:** stop writing the pooled loop's prefix as an on-disk regular table.
Materialize it into an attached in-memory catalog opened `(READ_WRITE)`, while opening the
base sample **read-only**. Pooled worker cursors resolve names via `search_path` — the loop
queries are used **verbatim** (no rewriting).

---

## 1. Why (measured payoff)

Benchmarked on the habitual_returner `#70` 732-query triple sweep, **small sample**
(1,417,244-row prefix ≈ 24 MB), worker-3, `memory_limit=8GB`, `threads=4`, cache dropped +
fresh process, 3 reps. Reference impl + raw scripts in `tests/loop_pool_bench/`
(`setting3_attach_pool.py`, `bench_prefix_materialize.py`, `bench_matz_rates.py`,
`results.md`).

| materialize target | time (min of 3) | disk written |
|---|---|---|
| attached `:memory:` (in RAM) | **1.80 s** | +0.0 MB |
| on-disk regular table | **3.58 s** | +24 MB |

- **~1.8 s saved per `con.loop`** and ~24 MB not written.
- The on-disk cost is a **single-threaded serialize/compress/checkpoint** step, **not** disk
  I/O bandwidth: measured ~4.7 MB/s block writes (disk nearly idle), the write phase runs at
  ~1 core. So the saving holds regardless of storage speed. `CHECKPOINT` adds nothing over
  the bare CTAS (flush is inline).
- Loop latency is **≥** the current path (setting3 loop 173 s vs setting1 214 s on the same
  workload; the delta is not fully isolated but parity is not in doubt).
- The scratch prefix is a **regular table in an in-memory database**, so it keeps the column
  statistics / plan quality of the current regular table — it is **not** a stats-less TEMP
  table.

---

## 2. Approved design (config-(a), base READ-ONLY)

Pool connection topology:
- Open the **base sample READ-ONLY** (`read_only=True`). The cache/sample is then physically
  unwritable — DuckDB blocks any write to it — so **no copy and no fingerprint guard are
  needed** (this replaces the earlier "work on a copy" idea).
- `ATTACH ':memory:' AS duckloop_scratch (READ_WRITE)` — the **`(READ_WRITE)` is mandatory**:
  the *default* `ATTACH ':memory:'` on a read-only primary fails with
  `Catalog Error: Cannot launch in-memory database in read-only mode!`. The explicit
  `(READ_WRITE)` overrides the inherited read-only access mode. (Verified on DuckDB 1.3.1.)
- Materialize **all** pooled-tier writes into `duckloop_scratch` (see §3, condition).
- Base tables resolve **bare** (base is the primary/default catalog) — no `s.`-qualification,
  no table copying.
- Each worker cursor runs `SET search_path='duckloop_scratch,<basedb>'` so bare prefix names
  resolve in scratch and bare base tables in the base. `<basedb>` =
  `conn.execute("SELECT current_database()").fetchone()[0]`.

Use a namespaced alias (`duckloop_scratch`) to avoid colliding with any agent object.

---

## 3. Exact change points (file / function anchors)

`wrap_pool_pertable` has **no own `_sample.py`**; it reuses the shared
`duckloop_variants/loop_sample_db/wrap_pool/_sample.py` (`_materialize_pool`, `_run_pool`)
via the assembled package `__path__`. `_pertable.py` monkeypatches `run_exec`/`run_passes`.

1. **Open base read-only + attach scratch** — both places a pooled connection is created:
   - `wrap_pool_pertable/_pertable.py::_open_rw_sample` (≈L51): currently
     `duckdb.connect(path, read_only=False)`. Change to `read_only=True`; after connect run
     `ATTACH ':memory:' AS duckloop_scratch (READ_WRITE)` (idempotent — skip if already
     attached). Rename the function accordingly (it is no longer "rw").
   - `wrap_pool_pertable/__init__.py` agent-connection setup (≈L150, the comment
     "open the sample READ-WRITE"): open the sample **read-only** and `ATTACH` scratch the
     same way. (The agent's own `execute()` runs read-only queries on the sample; only the
     pooled loop writes, and it writes to scratch.)

2. **Materialize into scratch** — shared `_sample._materialize_pool(conn, prefix, where)`
   (≈L1343 in `wrap_pool/_sample.py`): it currently materializes every CTE as a REGULAR table
   via `_materialize.materialize_prefix(conn, prefix, temp=False)` into the conn's default
   (base) catalog. Redirect the create target to `duckloop_scratch."<name>"` (still
   `CREATE OR REPLACE`, still one table per CTE). Base-table reads inside each CTE stay bare
   (resolve in the read-only base). Keep returning `eff=""`.

3. **Redirect the terminal sub-sample** — `_pertable.py::_subsample_terminal` (≈L70): it does
   `CREATE OR REPLACE TABLE "<term>" AS ...` (larger-sample tier). This is the **second**
   pooled-tier write; it must also target `duckloop_scratch."<term>"`. **Condition for a
   read-only base: every pooled-tier write must land in scratch.** Audit for any other
   `CREATE`/`INSERT` on the pooled path; if all are redirected, the base can be read-only. If
   one cannot be moved, that connection must stay read-write (then apply the copy/fingerprint
   guard to just that write).

4. **search_path per worker cursor** — shared `_sample._run_pool(...)` (≈L1379; cursor
   created at ≈L1397 `_tl.cur = conn.cursor()`): immediately after creating each cursor, run
   `SET search_path='duckloop_scratch,<basedb>'`. Compute `<basedb>` once and pass it in.
   Also set the same `search_path` on the main pool connection (for any non-pooled bare-name
   query). Note: **cursors do NOT inherit `search_path`** — it must be set per cursor.

5. **Loop queries / parts: unchanged.** No prefixing of base tables.

Reference implementation of the whole shape (standalone):
`tests/loop_pool_bench/setting3_attach_pool.py`.

---

## 4. Why it is safe — and why the OLD in-memory attempts were buggy

The retracted "fast" results in `tests/loop_pool_bench/results.md` (settings 1a/1c/1b/2,
~1–2 s, and the "~200× materialization source" conclusion) were a **table-name mismatch →
a query read an EMPTY table → fake-low latency** artifact. Those used config-(b): primary =
`:memory:`, base **attached as `s`**, which forced two error-prone rewrites — (a) regex-
qualify every base table with `s.`, and (b) copy `habitual_returner_labels` into memory. If
either slipped, a bare name resolved to a non-existent/empty table and the queries did no
work.

Config-(a) removes both rewrites: the base is the primary catalog, so base tables resolve to
the **real, populated** tables with no qualification and no copying. There is no place for a
name to silently point at an empty table. **`search_path` must include `<basedb>`** — if it
listed only `duckloop_scratch`, a bare base table would raise a loud "does not exist" error
(safe), not a silent empty read.

**Guard to add (carry over from the reference impl):** after materialize, assert the prefix
is non-empty and, through a worker-configured cursor, that the base tables the parts read are
non-empty; abort loudly otherwise. Optionally log `prefix_rows`. This makes the empty-table
class of failure impossible to report as a fast success.

---

## 5. Read-only / read-write semantics (verified, DuckDB 1.3.1)

| topology | result |
|---|---|
| base primary `read_only=True` + `ATTACH ':memory:'` (default) | ❌ `Cannot launch in-memory database in read-only mode!` |
| base primary `read_only=True` + `ATTACH ':memory:' AS s (READ_WRITE)` + `CREATE TABLE s.x …` | ✅ works |
| primary `:memory:` (rw) + `ATTACH base (READ_ONLY)` + `search_path='memory,base'` | ✅ bare base & prefix resolve; base writes blocked |

Takeaways: in-mem scratch **must** be read-write; the base **can** be read-only **iff** scratch
is attached with explicit `(READ_WRITE)`. Config-(c) (primary `:memory:`, base attached
read-only, `search_path`) is a valid alternative but a bigger restructure (primary catalog
changes from the base to `:memory:`); config-(a) with a read-only base is the smaller change
and is the approved one.

---

## 6. Scope decision

`_sample._materialize_pool` / `_run_pool` are **shared by `wrap_pool` and
`wrap_pool_pertable`**.
- **(A, recommended)** implement in the shared `wrap_pool/_sample.py` — both variants get the
  in-mem prefix (same benefit), one code path. `wrap_pool`'s own connection open would also
  need the read-only + attach change.
- **(B)** pertable-only: override `_materialize_pool`/`_run_pool` in `_pertable.py` (which
  already monkeypatches `run_exec`/`run_passes`), leaving `wrap_pool` on the disk path.

Pick per how broadly the change should apply.

---

## 7. Validation

- **Correctness:** run `wrap_pool_pertable/test_*` and `tests/loop_pool_bench`; diff loop
  outputs against the current regular-table version on the small sample — results must be
  **identical**, not merely fast.
- **No-write proof:** the base is opened read-only, so it cannot change; additionally confirm
  no `.wal` appears next to the sample and its size is unchanged after a `con.loop`.
- **Timing:** materialize time drops to the in-RAM figure (~half); loop time ≥ current.
- **Guard fires never on the happy path:** `prefix_rows > 0`, base tables non-empty.

---

## 8. Caveats

- `(READ_WRITE)` on the `:memory:` ATTACH is required (see §5) — the default fails on a
  read-only primary.
- Scratch uses the shared buffer pool under `memory_limit`; a very large prefix can spill to
  `temp_directory` (acceptable, same as any in-mem table).
- The **full-data confirmation tier** (`_sample._open_full_connection`, read-only, TEMP +
  batched) is separate — leave it as-is.
- The prefix no longer persists in the sample file between runs. Today it is
  `CREATE OR REPLACE`d every loop, so nothing was actually reused — this only removes disk
  residue and any accidental modification of the sample cache (a positive).
- Every pooled-tier write must be redirected to scratch for the base to be read-only (§3.3).

---

## 9. Rollback

Trivial: revert the base open to `read_only=False`, drop the `ATTACH`, point the materialize
and `_subsample_terminal` targets back at the base's main catalog, remove the per-cursor
`SET search_path`.

---

## 10. Persist-and-reuse extension (added 2026-09-02, verified)

Sections 1–9 keep the prefix **in memory** for one `con.loop`. This section adds **cross-call
reuse**: persist the prefix once, then on a later call attach it and query it in place (no
recompute, no read-back). All numbers below were verified **back-to-back same-process** on
worker-3 (habitual_returner `#70`, 732 queries, 1.42 M-row `name`); see
`tests/loop_pool_bench/results.md` (setting5 + correction banner) and
`test_cte_sampling/2026-09-02.md`.

### Key verified facts
- **Attaching a persisted NATIVE prefix and querying it in place is as fast as a TEMP/in-mem
  table.** Back-to-back: TEMP loop 226 s vs attached-native-file loop 218/209 s — no real
  difference. Attach itself is ~10 ms (catalog only, no data scan). **So on reuse you do NOT
  need to read/materialize the prefix back into RAM — just attach and loop.**
- **Persist as native, NOT Parquet.** A `read_parquet` **view** loops ~1.35× slower (291–312 s)
  because `read_parquet` re-decodes on every reference (the self-join hits `name` twice per
  query × 732). Native attaches directly and loops at temp speed. (If Parquet is unavoidable,
  materialize it into a table before the loop — don't query the view.)
- ⚠️ **This VM has ±1.8× run-to-run variance** (identical native-attach loop measured
  209/218/350/357/375 s across separate runs). Only back-to-back same-process numbers are
  trustworthy — the "attach is 1.75× slower" claim in earlier notes was variance, now retracted.
  Re-confirm `W` / `C_mem` / loop times on the target hardware before hard-coding a policy.

### Persist policy (conditional — persisting costs a one-time write `W`)
- `W` (native persist): hr-small ~1.4 s, sf1 ~11 s, sf10 ~88 s (≈ 0.06 s/MB of file).
- Reuse saves the recompute `C_mem` each time (hr-small ~1.8–3.4 s, sf1 ~6.4 s, sf10 ~59 s).
- Break-even ≈ `W / C_mem` ≈ **1–2 reuses**. So: **one-shot prefix → don't persist; likely
  reused → persist** (simplest robust rule: persist lazily on the 2nd sighting).
- **Validity gate:** a persisted prefix is reusable only if the prefix is **deterministic** and
  the **base is unchanged**. If the prefix draws a fresh random sample per run, the persisted
  copy is wrong — do not reuse. **Cache key = hash(prefix SQL) + base-DB version/fingerprint.**

### End-to-end flow
```
loop(prefix):
  key = (hash(prefix_sql), base_version)
  if native cache file exists for key:
      ATTACH '<cache>/prefix_<key>.duckdb' AS pfx (READ_ONLY)   # ~10 ms, no read
      SET search_path='pfx,<basedb>'                            # per pooled cursor too
  else:
      ATTACH ':memory:' AS scratch (READ_WRITE)                 # §2 config-(a)
      CREATE TABLE scratch.<name> AS (<prefix>)                 # in-RAM, no disk write
      SET search_path='scratch,<basedb>'                        # per pooled cursor
  run the sweep (worker pool preferred — §"pool" — bare names resolve via search_path)
  if reuse likely and not yet persisted:
      COPY FROM DATABASE scratch TO '<cache>/prefix_<key>.duckdb'   # native, one-time W
```

### Notes
- The pool (setting3, ~173 s) beats fused-sequential (~220 s) and is the bigger lever than
  storage form. The pool needs a **shared** prefix (attached regular table — `:memory:` on first
  call, the attached native file on reuse), **not** a TEMP table (temp is per-connection,
  invisible to the pool's cursors). This matches §2 config-(a).
- Reuse path opens the base READ-ONLY and attaches the cache file READ-ONLY — both immutable,
  so no copy/fingerprint dance is needed for the reuse call itself.
