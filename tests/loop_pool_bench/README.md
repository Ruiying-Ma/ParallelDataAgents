# loop_pool_bench — UNION-ALL batches vs 8-worker pool for the hr triple sweep

**Goal:** measure whether replacing the current sequential UNION-ALL batching with
an 8-worker pool (dynamic load balancing across non-uniform per-query times)
significantly reduces the wall-clock of the `con.loop` *sample pass* — using the
**exact queries from `#70`** of trial
`habitual_returner_discovery_vanilla_cmpr_budg_duckloop_wrap_sf100_gpt-5.6-sol_260812_025514`,
on the **small sample** database.

## What #70 actually is
Not a static query list — a 2-stage generation pipeline, all via `con.loop`:
1. `sweep_pairs_fast.py` → pair sweep (`top_k=0.02`) → `pair_results.csv`
2. `sweep_triples.py` → reads that CSV, builds a big `prefix` CTE (`name` = events ∪
   prefix-rows) + **~732 triple candidate queries**, then `con.loop(template,
   prefix=…, candidate_sql=[…732…], top_k=0.02, order_by=…)`

Both reconstructed from the trace (`sweep_pairs_fast.py`, `sweep_triples.py`; the
`_orig_*` files are the verbatim `cat >` bodies before edits). Deterministic on the
small sample, so re-running regenerates the identical `pair_results.csv` → identical
732 candidates.

## Design — capture-then-replay (both settings run the identical workload)
1. **`capture_queries.py`** runs the pipeline once and dumps the *exact* materialized
   prefix + 732 rendered parts to `captured/{prefix.sql, parts.jsonl, template.sql, meta.json}`.
   (It monkeypatches `con.loop`: runs the pair sweep for real → `pair_results.csv`;
   intercepts the triples `con.loop` to render+dump the parts without executing them.)
2. **`setting1_batched.py`** (baseline): materialize prefix as a **TEMP** table, run
   parts in fused **UNION-ALL chunks of 8, sequentially** (the runtime's `_run_batches`
   path). Logs materialize time + per-batch times + total.
3. **`setting2_pool.py`** (candidate): materialize prefix as a **regular table in a
   `:memory:` instance** (in-memory ⇒ TEMP-like latency, shared across cursors, no 8×
   copies, no disk/WAL), then run all parts via an **8-cursor `ThreadPoolExecutor`**
   (idle worker grabs next query). Logs materialize time + **full schedule** + total.

## Resource parity (identical under both)
`common.py`: `memory_limit = 8GB`, `threads = 4`, `temp_directory = .duckdb_tmp`.
- Setting 1: one query at a time, using all 4 threads.
- Setting 2: **one instance** with `threads=4` + `memory_limit=8GB` **shared by
  DuckDB's scheduler across the 8 concurrent cursors** — i.e. same *totals*, not 4×8.
  (This matches the request: migrate setting 1's threads+memory to setting 2.)

## Metrics captured
- **materialization time** of the prefix table (TEMP vs in-memory regular).
- **loop time** = time to process all 732 queries.
  - setting 1: `results/setting1.json` (per-batch seconds + ms/query).
  - setting 2: `results/setting2.json` (+ per-worker busy time) and
    `results/setting2_schedule.csv` = `query_idx, worker_idx, t_start_s, t_end_s, duration_s`
    (the "at time xx, query xx ran on worker xx" log for later analysis).

## How to run (on a worker with the small sample)
    bash run_on_worker.sh <worker-vm-name>
It: starts the VM, syncs this folder, copies the cached small sample to `db.duckdb`,
runs capture → setting1 → setting2, pulls `results/` + `captured/meta.json` back, stops the VM.

## Assumptions / things to validate on first run
- **Capture fidelity:** pipeline is deterministic on the small sample; first run
  should print `n_parts ≈ 732`. If it differs, the reconstruction/edits need a look.
- **setting 2 name resolution:** parts reference bare `name` + `habitual_returner_labels`
  (both created in `:memory:`); only the prefix's base-table reads are qualified `s.`
  via `common.qualify_base_tables`. Verify the materialize succeeds.
- **GIL/parallelism:** DuckDB releases the GIL during `execute`, so the thread pool
  gives real parallelism; if not observed, per-worker busy times will reveal it.
- **Memory:** 8 concurrent fan-out joins share one 8 GB limit → may spill (safe) under
  bursts of heavy customer-keyed triples; watch `.duckdb_tmp`.
