#!/usr/bin/env python3
"""Per-table flat-N sampler.

For EACH table in a task's cached full DB, reservoir-sample up to --rows rows
(exact; the whole table if it has fewer), and write the result to a NEW cached
sample database + a .sizes.json sidecar.

    ~/db_cache/<task>/sf<sf>/db.sample.pertable1m.duckdb   (+ .sizes.json)

Safety:
  * the full DB is opened READ-ONLY (ATTACH ... READ_ONLY) and never modified
    (fingerprint-verified before/after);
  * the output is a NEW filename, built to a ``.building`` temp then atomically
    renamed -- it NEVER overwrites an existing cache file (refuses if present).

Speed notes (reservoir is exact, so it must scan every row of every table -- the
floor is reading the full DB once, ~disk-throughput bound on the pd-standard HDD):
  * threads set high; preserve_insertion_order=false (sample order is irrelevant);
  * one pass per table; small tables (< --rows) are effectively full-copied;
  * tables are sampled sequentially -- on a single HDD, parallel readers wouldn't
    beat disk throughput, and DuckDB is single-writer to the output file anyway.
  * `inventory` (399M at sf100) dominates the cost; drop it with --skip if unused.

    python build_pertable_sample.py --task gender_spending_pattern --sf 100   # review, then run
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

import common

# Tasks sampled with ORDER BY random() LIMIT N instead of reservoir(N ROWS). DuckDB
# 1.3.1's reservoir over-weights a table's first rows, which skews any column that
# tracks physical order (sf10 catalog_sales is stored by date: a 1m sample is ~90%
# year 1998). gender_spending_pattern_b plants a sale-date attribute, so it needs an
# unbiased draw; so do its siblings _c / _d (2026-10-14). The other tasks keep their
# existing reservoir samples.
_RANDOM_LIMIT_TASKS = {"gender_spending_pattern_b", "gender_spending_pattern_c", "gender_spending_pattern_d"}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--task", default="gender_spending_pattern")
    ap.add_argument("--sf", default="100")
    ap.add_argument("--rows", type=int, default=1_000_000, help="rows per table (default 1M)")
    ap.add_argument("--out", default="db.sample.pertable1m.duckdb", help="output filename in the cache dir")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--memory-limit", default="24GB")
    ap.add_argument("--skip", default="", help="comma-separated tables to skip (e.g. inventory)")
    ap.add_argument("--full-sidecar", action="store_true",
                    help="also compute per-column NDV+width (re-scans the full DB -> ~2x slower)")
    a = ap.parse_args(argv)

    import duckdb

    full = common.db_path(a.task, a.sf, "full")
    if not full.is_file():
        raise SystemExit(f"full DB not found: {full}")
    out = full.parent / a.out
    sidecar = Path(str(out) + ".sizes.json")
    if out.exists():
        raise SystemExit(f"[refuse] output already exists (never overwrite cache): {out}")
    building = full.parent / (a.out + ".building")
    for p in (building, Path(str(building) + ".sizes.json")):
        if p.exists():
            p.unlink()  # clear a stale partial build
    skip = {s.strip() for s in a.skip.split(",") if s.strip()}

    # cache guard: the full DB must be byte/stat-identical before and after.
    guarded = common.guard_paths(full)
    fp_before = common.snapshot(guarded)

    conn = duckdb.connect(str(building))
    conn.execute(f"PRAGMA threads={int(a.threads)}")
    conn.execute("SET preserve_insertion_order=false")
    conn.execute(f"PRAGMA memory_limit='{a.memory_limit}'")
    conn.execute(f"ATTACH '{full}' AS src (READ_ONLY)")   # 'full' is a reserved word -> alias 'src'

    # (schema, table) for every base table, so NON-main schemas are recreated
    # faithfully -> schema-qualified refs (schema.table) resolve identically on the
    # sample. (Views are NOT recreated -- duckdb_tables() is tables only.)
    tbls = conn.execute(
        "SELECT schema_name, table_name FROM duckdb_tables() "
        "WHERE database_name='src' ORDER BY schema_name, table_name"
    ).fetchall()

    sample_counts, full_counts = {}, {}
    t_all = time.perf_counter()
    random_limit = a.task in _RANDOM_LIMIT_TASKS
    method = "random() LIMIT" if random_limit else "reservoir"
    print(f"[build] {a.task} sf{a.sf}: {method}({a.rows:,}) per table -> {out.name}")
    for sch, t in tbls:
        fc = conn.execute(f'SELECT count(*) FROM src."{sch}"."{t}"').fetchone()[0]
        full_counts[t] = fc
        if t in skip:
            print(f"  {sch}.{t:24} SKIPPED (full={fc:,})")
            continue
        if sch != "main":
            conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{sch}"')
        t0 = time.perf_counter()
        if not random_limit:
            draw = f"USING SAMPLE reservoir({a.rows} ROWS)"
        elif fc <= a.rows:
            draw = ""                                    # whole table
        else:
            draw = f"ORDER BY random() LIMIT {a.rows}"
        conn.execute(f'CREATE TABLE "{sch}"."{t}" AS SELECT * FROM src."{sch}"."{t}" {draw}')
        sc = conn.execute(f'SELECT count(*) FROM "{sch}"."{t}"').fetchone()[0]
        sample_counts[t] = sc
        print(f"  {sch}.{t:24} {sc:>9,} / {fc:>13,}   ({time.perf_counter()-t0:.1f}s)")
    conn.execute("CHECKPOINT")
    conn.close()

    common.assert_unchanged(fp_before, common.snapshot(guarded), where=full.name)

    # sidecar: cheap counts by default; optional full NDV+width (re-scans full DB).
    if a.full_sidecar:
        sys.path.insert(0, str(common.REPO / "tasks"))
        import _sample_db_common
        _sample_db_common.write_sizes_sidecar(str(building), str(full))
        os.replace(str(building) + ".sizes.json", str(sidecar))
    else:
        Path(str(building) + ".sizes.json").write_text(
            json.dumps({"sample": sample_counts, "full": full_counts}, indent=2, sort_keys=True))
        os.replace(str(building) + ".sizes.json", str(sidecar))
    os.replace(str(building), str(out))

    print(f"[build] DONE in {time.perf_counter()-t_all:.0f}s -> {out}  (+ {sidecar.name})")


if __name__ == "__main__":
    main()
