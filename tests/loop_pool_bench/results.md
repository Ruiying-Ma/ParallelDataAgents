# loop batches-vs-pool — results

**Workload:** the exact `#70` triple sweep (732 queries) from trial
`…duckloop_wrap_sf100_gpt-5.6-sol_260812_025514`, on the **small sample**.
**Resources (all runs):** `memory_limit=8GB`, `threads=4`.

---

## ⚠️ CORRECTION (2026-09-02): the prior in-memory numbers were an artifact

The earlier "fast" in-memory/attach rows (**1a / 1c / 1b / 2**, ~1–2 s) and the
"**~200× from the materialization source**" conclusion are **RETRACTED**. Those runs
hit a **table-name mismatch → a part read an EMPTY table**, so the queries did almost
no work and the latency was fake-low. The whole "sample-as-main is slow / `s.`-attach
is fast" story built on those numbers does **not** hold.

**Trustworthy numbers:**
- **setting1** — `214.3 s` loop (sample-as-main, TEMP `name`, fused UNION-ALL ×8). Honest.
- **setting3** — this run, with explicit guards that the tables are non-empty and the
  cache is untouched (below).

The concurrency sweep at the bottom is from the same suspect (empty-table) regime — treat
its **absolute** numbers as invalid; only the qualitative "workers ≈ cores" may survive.

---

## setting3 — attached-`:memory:` prefix + 8-worker pool (2026-09-02, worker-3)

**Goal of this experiment**
1. Show pooled workers **do not need an on-disk regular table** for the shared prefix.
2. Show the latency is **as good as or better than setting1**.

**How (config-(a), `setting3_attach_pool.py`):** open a *throwaway copy* of the sample
READ-WRITE, `ATTACH ':memory:' AS scratch`, `CREATE TABLE scratch."name" AS (<prefix>)`
reading base tables **bare** from the primary (no `s.`-qualify, no label copy), then run
all 732 parts through an 8-cursor `ThreadPoolExecutor`, each cursor
`SET search_path='scratch,<basedb>'` so bare `name` + base tables resolve. Two guards:
cache fingerprint (size+mtime) asserted identical before/after; prefix and base tables
asserted non-empty through a worker cursor before the timed loop.

**Setup:** `memory_limit=8GB`, `threads=4`; 3 reps (OS page cache dropped before each);
worker-3 (`parallel-worker-3-gender-spending-pattern-3`, 4 vCPU / 31 GiB).

**Data sizes:** sample DB = 70.3 MiB (73,674,752 B) · prefix `name` = 1,417,244 rows ·
`habitual_returner_labels` = 2,000 rows · 732 parts (each returns 1 row → 732 result rows).

| setting | prefix location | table written to disk? | materialize | loop (min of 3) | total | cache | validity |
|---|---|---|---|---|---|---|---|
| setting1 (prior session) | sample-as-main, TEMP | TEMP (no persist) | ~2–3 s | **214.3 s** | ~217 s | — | honest |
| **setting3** (this run) | attached `:memory:` (`scratch`) | **NO** | **1.85 s** | **173.0 s** | **174.9 s** | unchanged | honest (prefix 1.42 M, labels 2 000, 732 rows) |

setting3 per-rep loop: **178.83 / 173.02 / 177.81 s**. Per-worker busy ≈ 173–179 s across
all 8 (fully saturated; query counts 64–115 via work-stealing).

### Conclusions (against the two goals)
1. **No regular on-disk table needed.** The prefix lived only in an attached `:memory:`
   catalog, shared across all 8 pooled cursors, and produced 732 real results. Materialize
   was 1.85 s in RAM (vs writing a persistent table + WAL). ✅
2. **Latency ≥ setting1.** 173.0 s vs 214.3 s (≈ 1.24× faster). ✅

### Prefix materialize cost — in-RAM (attached `:memory:`) vs on-disk regular table
`bench_prefix_materialize.py`, same 1.42 M-row prefix, 3 reps each, cache dropped before
each, fresh process per run (cache fingerprint unchanged; only a throwaway copy written):

| materialize target | time (min of 3) | disk written |
|---|---|---|
| attached `:memory:` (`scratch.name`) | **1.80 s** | +0.0 MB |
| on-disk regular table (`main.name`) | **3.58 s** | +24 MB |
| on-disk regular + explicit `CHECKPOINT` (timed) | 3.58 s | +24 MB |

Both do the **same compute**; the ~**1.8 s** gap (≈ 2×) is the **pure disk-write cost** of
persisting the 1.42 M-row (~24 MB) prefix. `CHECKPOINT` adds nothing over the bare CTAS, so
the on-disk write flushes inline (no deferred cost hiding). This is the concrete payoff of
goal 1: the attached-`:memory:` prefix **saves ~1.8 s (and ~24 MB of writes) per `con.loop`
materialization** — while remaining shared across the pooled cursors. Raw: run output only.

### What the on-disk cost actually is — CPU/serialization, NOT disk I/O
`bench_matz_rates.py` (4 vCPU Xeon @2.2 GHz, 3 reps, cache dropped, measured over the CTAS
window; disk includes `CHECKPOINT` so the flush I/O is counted; `/proc/self/io` +
`getrusage`):

| mode | wall | CPU-s | cores busy | block writes | write rate | read rate |
|---|---|---|---|---|---|---|
| in-RAM (`scratch`) | 2.83 s | 8.86 | **3.1** | 0 MB | **0 MB/s** | ~0.8 MB/s |
| on-disk regular | 5.05 s | 11.0 | **2.2** | 23.9 MB | **~4.7 MB/s** | ~0.5 MB/s |

- **I/O rate ~4.7 MB/s** — orders of magnitude below SSD bandwidth; the disk is nearly idle.
  The on-disk write is **not I/O-throughput-bound**.
- Isolating the write phase (disk − mem): **+~2.2 s wall for +~2.1 CPU-s → ~1 core** ⇒ the
  extra step is a **single-threaded, CPU-bound storage-write path** (column compression +
  block encoding + checkpoint/fsync). Average parallelism drops 3.1 → 2.2 because the fast
  parallel compute is followed by a serial write/checkpoint tail.
- **Implication:** the in-`:memory:` saving comes from **skipping DuckDB's serialize-compress-
  checkpoint step**, not from avoiding a slow disk — so it would **not** shrink on faster
  storage.

(These absolute walls — 2.8 s / 5.0 s — ran higher than the 1.8 s / 3.6 s above; GCP
fresh-VM run-to-run variance. The rates and the single-threaded-write structure are stable;
the ~2.2 s write delta matches the earlier ~1.8 s.) Raw: run output only.

### ⚠️ Open question — the 214 → 173 delta is not yet isolated
setting1's 214.3 s is from a **prior session**; setting3's 173 s is this session. So the
~19% gap could be **(a)** the pool's continuous 8-way work-stealing vs fused-UNION-ALL-×8
sequential, **(b)** warm OS/page cache or other cross-session/environment differences, or
**(c)** both. To attribute it, re-run **setting1 in this same session on worker-3** (same
copy, same dropped-cache protocol) for a controlled baseline. Until then, the safe claim is
only "**as good as, plausibly a bit better**" — the headline result stands (goal 1 fully;
goal 2 at least parity), the *magnitude* of the speedup is unconfirmed.

Raw: `results/setting3.json`, `results/setting3_schedule.csv`.

---

## (RETRACTED) earlier six-way table — kept for provenance, numbers INVALID

The rows below reflect the empty-table artifact and are retained only so the retraction is
traceable. Do not cite them.

| setting | conn main | `name` table | materialize source | batching | loop |
|---|---|---|---|---|---|
| 1  | sample | TEMP    | bare-from-main | fused UNION-ALL ×8 | 214.3 s (honest) |
| 2c | sample | TEMP    | bare-from-main | individual         | 435.7 s (honest) |
| 1a | `:memory:`+attach | TEMP | `s.`-qualified attach | fused ×8 | ~~1.08 s~~ INVALID |
| 1c | `:memory:`+attach | regular | `s.`-qualified attach | fused ×8 | ~~1.29 s~~ INVALID |
| 1b | `:memory:`+attach | regular | `s.`-qualified attach | individual | ~~2.46 s~~ INVALID |
| 2  | `:memory:`+attach | regular | `s.`-qualified attach | ind. + 8-worker pool | ~~1.76 s~~ INVALID |

## (SUSPECT) concurrency sweep — absolute numbers from the empty-table regime
workers 1/2/4/8/16 → 3.16 / 1.84 / 1.55 / 1.57 / 1.57 s. Absolute values invalid; the only
possibly-durable takeaway is **pool workers ≈ core/threads count** (saturates at 4).
Raw: `results/setting2_workers.json`.

---

## setting5 — persist prefix → cold-ATTACH (no read) → run the 732-query loop (2026-09-02)

> ### ⚠️⚠️ VERIFIED CORRECTION (supersedes everything below in this section)
> The single-run numbers below (native 375 s, parquet 447 s) and the "attach is 1.75–2× slower /
> attached-catalog is the culprit" conclusions were **run-to-run VM variance**, not real. A
> **source** check (`attached_database.cpp`: the TEMP catalog and an attached `:memory:` DB are
> built identically — same `SingleFileStorageManager`+`DuckCatalog`+`DuckTransactionManager`)
> showed there's no structural reason attach should be slower, which prompted **controlled
> back-to-back** re-measurement (one process, cold before each loop, 2 rounds):
>
> | `name` representation | loop (r1 / r2) |
> |---|---|
> | TEMP table | 226.5 / 227.3 s |
> | attached **native file** (read-only) | **218.5 / 209.5 s**  ← ≈ temp |
> | attached **`:memory:`** table | 205.3 / 223.4 s  ← ≈ temp |
> | **parquet `read_parquet` view** | **291.3 / 311.9 s**  ← ~1.35× slower (real) |
>
> **Corrected findings:**
> 1. **Attached native ≈ TEMP.** Persist as a native file, attach read-only, query **in place
>    (no read)** = same speed as a TEMP table. The "375 vs 220" gap was variance. So
>    "attach, no read" is a **valid fast reuse path** for native — NOT a false economy.
> 2. **Only the Parquet *view* is genuinely slower** (~1.35×), because `read_parquet` re-decodes
>    on every `name` reference (self-join hits it 2× × 732). Materialize parquet into a table if used.
> 3. Plan identical (EXPLAIN); storage form (temp / native / `:memory:`) is irrelevant under fused.
> 4. **The pool (setting3, 173 s) is the real speedup lever**, not the prefix's storage form.
>
> **Lesson:** this VM has ±40–70% run-to-run variance; only **back-to-back same-process**
> comparisons are trustworthy. The single-run journey below (215→375→351→350…) is kept as a
> record of the *wrong* path — do not cite its numbers.

**Question:** instead of materializing the prefix (setting1) or reading it back into RAM,
can we just **persist it, ATTACH it, and run the loop directly over the attached prefix**
(lazy paging, "no read")? Test: build prefix in memory → persist (native / parquet
separately) → **drop OS cache** → attach/open → run the 732 parts (fused UNION-ALL ×8, same
as setting1). Same sf100 small sample as setting1. Base opened READ-ONLY.
Script: `setting5_persist_attach_loop.py`.

| format | C (build in-mem) | W (persist) | attach | loop | attach+loop | result rows |
|---|---|---|---|---|---|---|
| native  | 3.36 s | 1.37 s | 0.014 s | **375.6 s** | 375.6 s | 732 ✓ |
| parquet | 3.20 s | 0.76 s | 0.042 s | **446.9 s** | 447.0 s | 732 ✓ |

**setting1 e2e (materialize TEMP + loop):** ~216 s.

### Verdict: "attach, no read" is ~1.75–2× SLOWER than setting1 — a false economy
- The **attach is free** (10–40 ms, cache-insensitive — catalog/footer only). But the **loop
  runs far slower over the attached prefix** than over a materialized TEMP table.
- **parquet (447 s, worst):** `name` is a `read_parquet` **view** → re-decoded on *every*
  reference; the triple queries hit `name` several times each × 732 → massive repeated decode,
  no buffer-pool caching.

### Why native is slower — VERIFIED (my first two guesses were wrong)
Diagnosed with EXPLAIN + a same-session control (2026-09-02, worker-3):
1. **NOT a worse plan / fan-out.** `EXPLAIN` of a loop query over a TEMP `name` vs the attached
   read-only `pfx.name` gives **identical plans** — both push the selective filters
   (`row_type`, `prefix_id`, `activity`, `date_kind`) *into* the `name` scans (filter-then-join),
   both estimate the self-join at ~1.2 M rows. Same operator/join order. So the fan-out theory
   is **false**.
2. **NOT a cross-session artifact.** Same-session control: temp-loop = **220.6 s** (reproduces
   setting1's 214 s), attached-native = **375.6 s**. So attached is genuinely ~1.7× slower
   *within one session*, not because the 214 s baseline was from an easier prior session.
3. **The gap is on HEAVY queries, execution-level.** `EXPLAIN ANALYZE` of a *light* query
   (part 0) is identical (temp 76 ms ≈ attached 73 ms/query) — so the difference doesn't show
   on light queries; it accumulates on the heavy ones (loop avg ≈ 0.30 s temp vs 0.51 s attached).
   ("Heavy" = candidates whose filters match many `name` rows, e.g. common `activity='store_sales'`
   / common `prefix_id` → large filtered scans + a bigger `customer_primary` self-join fan-out.)
4. **NOT decompression either.** Persisting `name` **uncompressed** (`force_compression=
   'uncompressed'`, 231 MB) vs compressed (35 MB) gave **the same loop time** (350.0 s vs 357.0 s).
   So re-decompressing the attached columns is **not** the cause.

5. **NOT file-backed either.** A regular table in an attached **`:memory:`** database (attached
   catalog, in-RAM) loops in **350.9 s** — identical to the attached **file** (350–357 s). So
   memory-vs-file makes no difference; being in an **attached database** is what costs.

**Net — FOUR hypotheses tested and rejected. Isolated cause: the *attached catalog* itself.**
Same session, same fused loop, `name` = 1.42 M rows:

| `name` representation | loop |
|---|---|
| TEMP table (temp catalog, in-RAM) | **220 s** |
| attached `:memory:` regular table | 351 s |
| attached file, uncompressed | 350 s |
| attached file, compressed | 357 s |

Ruled out: ❌ plan (identical) · ❌ cross-session (temp reproduces 220 s) · ❌ compression
(uncompressed = compressed) · ❌ file-backed (`:memory:`-attached = file-attached). **What's
left:** a table in **any attached database** (`:memory:` or file) is ~1.6× slower than a
**TEMP/in-connection table** for this repeated self-join loop. The exact DuckDB-internal reason
is **not pinned** (would need source-level profiling) — plausibly TEMP tables use a lighter
in-connection storage/scan path than attached-catalog tables, but I won't assert it after four
wrong guesses. **Practical rule (solid): keep the reused prefix as a TEMP/in-connection table,
not in an attached database.**

Caveat on setting3: its fast 173 s came from the **8-worker pool**, not the attached-`:memory:`
representation — attached-`:memory:` under *fused* UNION-ALL is 351 s (slow). So setting3's win
was the pool; the in-mem-attached prefix is not inherently faster than TEMP under fused.

### Loop-time ranking (same sample, 732 queries)
| approach | prefix representation | loop |
|---|---|---|
| setting3 | in-mem regular table + 8-worker pool | **173 s** |
| setting1 | TEMP table + fused UNION-ALL | 214 s |
| setting5 native | disk file attached READ-ONLY + fused | 375 s |
| setting5 parquet | `read_parquet` view + fused | 447 s |

**Takeaway:** materialize the prefix into an **in-connection table** (TEMP or in-mem regular) —
that's the fast path. Attaching an external persisted file (or a Parquet view) makes the loop
1.75–2× slower, so for reuse **read the prefix back into a table** (~3–8 s) rather than
attaching-and-querying-in-place; the small read cost is far outweighed by the much faster loop.
Guard: `total_result_rows=732` both formats → not the empty-table artifact; the times are real.
