#!/usr/bin/env python3
"""Build ONE task's cached full DuckDB database for one scale factor, exactly as
the task's own ``setup()`` builds it on a cache miss (copy base -> task
transform -> ``_db_cache.save_full_db``), but WITHOUT writing any task files or
project directory.

HARNESS-ONLY. Runs ON the worker:

    python build_full_cache.py --task fd_hard --sf 20

Safety:
  * refuses if ``~/db_cache/<task>/sf<sf>/db.duckdb`` already exists (never
    replaces a cached database);
  * the base ``tpcds/databases/base_sf<sf>.duckdb`` is only read (copied) and
    fingerprint-checked before/after;
  * the build happens in ``~/db_cache/<task>/sf<sf>/.build_full.duckdb`` (a stale
    one from an interrupted run is removed), then ``save_full_db`` publishes it
    read-only and the temp file is deleted.

Verification (after the build, on the cached file, read-only):
  * same tables / columns / types as the task's reference cache (``--ref-sf``,
    default 10);
  * every table's row count equals the base's (fd_hard, gender_spending_pattern,
    correlated_pairs: the transforms add/drop columns, not rows; correlated_pairs
    tables are renamed via schema_map.json); habitual_returner_discovery's extra
    ``habitual_returner_labels`` has one row per customer;
  * correlated_pairs: the de-identification map equals the committed schema_map.json.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import shutil
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "tasks"))
import _db_cache  # noqa: E402
import duckdb  # noqa: E402


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def fingerprint(p: Path) -> tuple:
    st = p.stat()
    with open(p, "rb") as f:
        head = hashlib.sha256(f.read(8 << 20)).hexdigest()
    return (st.st_size, st.st_mtime, st.st_ino, head)


def load_task(task: str):
    spec = importlib.util.spec_from_file_location(f"_task_{task}", REPO / "tasks" / task / "run.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def transform(task: str, mod, db: Path):
    """The cache-miss branch of each task's setup(), minus the copy + save."""
    if task in ("fd_hard", "fd_hard_a", "fd_hard_b", "fd_hard_c"):
        mod._inject_visit_segment(db)
    elif task in ("habitual_returner_discovery", "habitual_returner_discovery_v2",
                  "habitual_returner_discovery_v2_v1"):
        mod._inject_labels(db)
    elif task == "trend_diagnosis_v2":
        mod._inject_trend_spike(db)     # modify_db.sql: value-only update of store_sales
    elif task in ("trend_diagnosis_a", "trend_diagnosis_a_c"):
        mod._inject_trend_spike(db)     # value-only update of 2002 net_paid (+ derived) in 3 sales tables
    elif task in ("gender_spending_pattern", "gender_spending_pattern_a", "gender_spending_pattern_b",
                  "gender_spending_pattern_c", "gender_spending_pattern_d"):
        con = duckdb.connect(str(db))
        con.execute(mod.ITEM_BINARY_SQL)
        mod._build_all_sales(con)
        stats, T = mod._compute_stats(con)
        mod._apply_synthesis(con, stats, T)
        con.close()
        log(f"gsp synthesis complete (T = {T:,.0f})")
    elif task in ("correlated_pairs", "correlated_pairs_v1", "correlated_pairs_v2"):
        sm = mod.build_full_db(db)
        committed = json.loads((REPO / "tasks" / task / "schema_map.json").read_text())
        if sm != committed:
            raise SystemExit("[abort] de-identification map differs from the committed schema_map.json")
        log("cp schema_map matches the committed schema_map.json")
    else:
        raise SystemExit(f"[abort] unsupported task {task!r}")


# Schema reference for a task with no cache of its own yet: the task it was
# derived from (same tables / columns / types, different ground truth).
_REF_TASK = {"habitual_returner_discovery_v2": "habitual_returner_discovery",
             # hr_v2_v1: same schema as hr_v2 (only the label chain differs)
             "habitual_returner_discovery_v2_v1": "habitual_returner_discovery_v2",
             # fd_hard variants: same schema as fd_hard (store_sales + ss_visit_segment)
             "fd_hard_a": "fd_hard", "fd_hard_b": "fd_hard", "fd_hard_c": "fd_hard",
             # gsp_a: same schema as gsp (value-only net_paid synthesis)
             "gender_spending_pattern_a": "gender_spending_pattern",
             "gender_spending_pattern_b": "gender_spending_pattern",
             "gender_spending_pattern_c": "gender_spending_pattern",
             "gender_spending_pattern_d": "gender_spending_pattern",
             # value-only injection: the schema must equal the base DB's own
             "trend_diagnosis_v2": "__base__",
             "trend_diagnosis_a": "__base__",
             "trend_diagnosis_a_c": "__base__",
             # cp_v1: same de-identified schema as correlated_pairs (only data differs)
             "correlated_pairs_v1": "correlated_pairs",
             "correlated_pairs_v2": "correlated_pairs"}


def schema(con) -> dict:
    rows = con.execute(
        "SELECT table_name, column_name, data_type FROM duckdb_columns() "
        "WHERE database_name = current_database() ORDER BY table_name, column_index").fetchall()
    out: dict = {}
    for t, c, ty in rows:
        out.setdefault(t, []).append((c, ty))
    return out


def counts(con) -> dict:
    tbls = [r[0] for r in con.execute(
        "SELECT table_name FROM duckdb_tables() WHERE database_name = current_database()").fetchall()]
    return {t: con.execute(f'SELECT count(*) FROM "{t}"').fetchone()[0] for t in tbls}


def verify(task: str, sf: str, ref_sf: str, cached: Path, base: Path):
    c = duckdb.connect(str(cached), read_only=True)
    new_schema, new_counts = schema(c), counts(c)
    c.close()
    ref_task = _REF_TASK.get(task, task)
    ref = base if ref_task == "__base__" else _db_cache.cached_full_db(ref_task, ref_sf)
    if ref is None and ref_task != task:
        # e.g. fd_hard_a on a worker without fd_hard's cache: its own sf<ref_sf> cache has the same schema
        ref = _db_cache.cached_full_db(task, ref_sf)
        if ref is not None:
            ref_task = task
    if ref is None:
        raise SystemExit(f"[verify] no reference cache sf{ref_sf} for {ref_task}")
    r = duckdb.connect(str(ref), read_only=True)
    ref_schema = schema(r)
    r.close()
    # tasks that drop columns from the base (trend_diagnosis_a: money columns) declare
    # the rule as ``dropped_column(table, column, type)`` in their run.py
    drop_rule = getattr(load_task(task), "dropped_column", None) if ref_task == "__base__" else None
    if drop_rule is not None:
        ref_schema = {t: [(c, ty) for c, ty in cols if not drop_rule(t, c, ty)]
                      for t, cols in ref_schema.items()}
    if task == "correlated_pairs_v2":
        # v2 converts client.cli_birth_year into client.cli_age in place (same position/type)
        ref_schema = {t: [(("cli_age" if (t == "client" and c == "cli_birth_year") else c), ty)
                          for c, ty in cols] for t, cols in ref_schema.items()}
    if new_schema != ref_schema:
        flat = lambda sc: {(t, c, ty) for t, cols in sc.items() for c, ty in cols}
        diff = sorted(flat(new_schema) ^ flat(ref_schema))
        raise SystemExit(f"[verify] schema differs from {ref_task} sf{ref_sf} cache: {str(diff)[:2000]}")
    b = duckdb.connect(str(base), read_only=True)
    base_counts = counts(b)
    b.close()
    rename = {t: t for t in base_counts}
    if task in ("correlated_pairs", "correlated_pairs_v1", "correlated_pairs_v2"):
        sm = json.loads((REPO / "tasks" / task / "schema_map.json").read_text())
        rename = {t: sm[t]["table"] if t in sm else t for t in base_counts}
    bad = []
    for t, n in base_counts.items():
        nt = rename[t]
        if nt in new_counts and new_counts[nt] != n:
            bad.append((t, n, new_counts[nt]))
    missing = [rename[t] for t in base_counts if rename[t] not in new_counts]
    extra = sorted(set(new_counts) - {rename[t] for t in base_counts})
    if task in ("habitual_returner_discovery", "habitual_returner_discovery_v2",
                "habitual_returner_discovery_v2_v1"):
        if extra != ["habitual_returner_labels"]:
            raise SystemExit(f"[verify] unexpected extra tables {extra}")
        if new_counts["habitual_returner_labels"] != base_counts["customer"]:
            raise SystemExit("[verify] labels rows != customer rows")
    elif extra:
        raise SystemExit(f"[verify] unexpected extra tables {extra}")
    if bad or missing:
        raise SystemExit(f"[verify] row counts differ from base: {bad}  missing: {missing}")
    log(f"verify OK: schema == {ref_task} sf{ref_sf} cache ({len(new_schema)} tables); "
        f"row counts == base; total rows {sum(new_counts.values()):,}")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--task", required=True)
    ap.add_argument("--sf", required=True)
    ap.add_argument("--ref-sf", default="10")
    ap.add_argument("--verify-only", action="store_true", help="only verify an existing cache entry")
    a = ap.parse_args(argv)

    base = REPO / "tpcds" / "databases" / f"base_sf{a.sf}.duckdb"
    dst = _db_cache.full_db_path(a.task, a.sf)
    if a.verify_only:
        verify(a.task, a.sf, a.ref_sf, dst, base)
        return
    if dst.exists():
        raise SystemExit(f"[refuse] cached full DB already exists (never replace): {dst}")
    if not base.is_file():
        raise SystemExit(f"[abort] base not found: {base}")

    mod = load_task(a.task)
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.parent / ".build_full.duckdb"
    for p in (tmp, Path(str(tmp) + ".wal")):
        if p.exists():
            p.unlink()
    fp0 = fingerprint(base)
    t0 = time.time()
    log(f"copy {base} -> {tmp}")
    shutil.copy2(base, tmp)
    os.chmod(tmp, 0o644)
    log(f"transform ({a.task})")
    transform(a.task, mod, tmp)
    if fingerprint(base) != fp0:
        raise SystemExit("[abort] base DB changed during the build")
    log("save_full_db")
    _db_cache.save_full_db(a.task, a.sf, tmp)
    tmp.unlink()
    log(f"built {dst} ({dst.stat().st_size/1e9:.2f} GB) in {time.time()-t0:.0f}s")
    verify(a.task, a.sf, a.ref_sf, dst, base)


if __name__ == "__main__":
    main()
