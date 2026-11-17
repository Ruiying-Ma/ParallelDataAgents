# test_fk_sample — regression tests for FK-preserving sampling

The FK-integrity fix now lives **in the live variant**:
`duckloop_variants/loop_sample_db/mat_para_sample_trim/_sample_db.py`.

`build_sample_db(...)` there samples each table (the stratified `min_rows` /
`max_rows` / `sample_ratio` rule) and then, by default (`fk_preserve=True`),
transitively closes foreign keys — adding back every parent row referenced by a
sampled child row (fixpoint, so snowflakes close) — so the sampled joined
relation is a faithful subset of the full join and cross-table determinants are
no longer false-negatived. Pass `fk_preserve=False` for the old (broken)
independent-per-table behavior.

This folder is now just the **test harness** for that feature:
- `fk_sample.py` — a thin shim that re-exports the variant's `build_sample_db`,
  `fk_close`, `dangling_counts`, `TPCDS_FK_EDGES` (loaded by path), plus a
  `build_fk_sample_db(...)` convenience = `build_sample_db(..., fk_preserve=True)`.
- `test_synthetic.py` — hermetic <1s unit test on a tiny star+snowflake schema.
- `test_sf1.py` — integration/regression test on real TPC-DS sf1 (~1-2 min).

## Run
```bash
python3 test_fk_sample/test_synthetic.py
python3 test_fk_sample/test_sf1.py
```

## What the tests assert
Each builds two samples and compares:
- `fk_preserve=False` → dangling FKs > 0 **and** the true FD shows violations
  (false negative). *Old behavior / bug.*
- `fk_preserve=True` (variant default) → dangling FKs == 0 **and** the true FD
  has 0 violations. *Fix.*

## Notes
- New API on the variant: `build_sample_db(..., fk_preserve=True|False, fk_edges=None)`,
  standalone `fk_close(sample_db, source_db, edges=None)`, `dangling_counts(sample_db, edges=None)`,
  and CLI `--no-fk-preserve`. The FK graph `TPCDS_FK_EDGES` is hardcoded (column
  names verified against a real TPC-DS DB); edges that don't apply to the actual
  schema are skipped, so it's a no-op on non-TPC-DS databases.
- The runner already calls `build_sample_db(...)` without `fk_preserve`, so it
  now gets FK preservation automatically. Any experiment **resumed** after this
  change will build FK-preserving samples — note that mixes with earlier trials
  that used the old (broken) sampler.
