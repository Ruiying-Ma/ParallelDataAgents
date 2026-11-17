#!/usr/bin/env python3
"""Verdict helper: build injected sf10 DBs from base_sf10 and run each trial's
DELIVERABLE sql against its task.md pass criterion. Prints a per-task result.

The deliverable sql (NOT the agent's text) is the answer. Pass criteria:
  fd_hard        : violating_groups == 0            (exact FD; set is minimal = GT size 3)
  correlated_pairs: n_pairs>=10000 AND abs_pearson>=0.9  (the `pass` column)
  gsp            : avg_diff > 47
  gsp_hard       : avg_diff > 13   (uses the gsp_3 injected DB)
  habitual       : coverage == 1.0 AND purity == 1.0
"""
import importlib.util
import os
import shutil
import sys
import time
from pathlib import Path

import duckdb

REPO = Path("/home/ruiying021120/ParallelAgents")
sys.path.insert(0, str(REPO / "tasks"))
import _db_cache  # noqa: E402
BASE = REPO / "tpcds" / "databases" / "base_sf10.duckdb"
RESULTS = REPO / "parallel_results"


def load(task, mod="run"):
    p = REPO / "tasks" / task / f"{mod}.py"
    spec = importlib.util.spec_from_file_location(f"{task}_{mod}", p)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def _copy_base(dst):
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_name(dst.name + ".building")
    if tmp.exists():
        tmp.unlink()
    shutil.copy2(str(BASE), str(tmp))
    os.chmod(str(tmp), 0o644)
    return tmp


def build_db(db_task, kind):
    """Build/cache the injected sf10 full DB for db_task; return its path."""
    dst = _db_cache.full_db_path(db_task, "10")
    if dst.is_file():
        print(f"[build] {db_task}: cached -> {dst}", flush=True)
        return dst
    t0 = time.time()
    tmp = _copy_base(dst)
    tr = load(db_task)
    print(f"[build] {db_task}: applying {kind} ...", flush=True)
    if kind == "inject_visit_segment":
        tr._inject_visit_segment(tmp)
    elif kind == "inject_labels":
        tr._inject_labels(tmp)
    elif kind == "cp_full":
        tr.build_full_db(tmp)
    elif kind == "gsp_synth":
        con = duckdb.connect(str(tmp))
        con.execute(tr.ITEM_BINARY_SQL)
        tr._build_all_sales(con)
        stats, T = tr._compute_stats(con)
        tr._apply_synthesis(con, stats, T)
        con.close()
    else:
        raise ValueError(kind)
    os.replace(str(tmp), str(dst))
    print(f"[build] {db_task}: DONE ({time.time()-t0:.0f}s) -> {dst}", flush=True)
    return dst


def deliverable(task):
    d = sorted(RESULTS.glob(f"{task}/trials/*gpt-5.6-sol_2608*"))[-1]
    fn = {"fd_hard": "fd_determinant.sql", "correlated_pairs": "correlated_pairs.sql",
          "gender_spending_pattern": "shopping_attributes.sql",
          "gender_spending_pattern_hard": "shopping_attributes.sql",
          "habitual_returner_discovery": "pattern.sql"}[task]
    return d, (d / "work" / fn).read_text()


def run_sql(db, sql):
    con = duckdb.connect(str(db), read_only=True)
    con.execute("PRAGMA memory_limit='22GB'")
    con.execute("PRAGMA threads=8")
    try:
        cur = con.execute(sql.rstrip().rstrip(";"))
        cols = [c[0] for c in cur.description]
        row = cur.fetchone()
        return dict(zip(cols, row))
    finally:
        con.close()


# task -> (db_task, build_kind)
JOBS = [
    ("fd_hard", "fd_hard", "inject_visit_segment"),
    ("correlated_pairs", "correlated_pairs", "cp_full"),
    ("gender_spending_pattern", "gender_spending_pattern", "gsp_synth"),
    ("gender_spending_pattern_hard", "gender_spending_pattern_3", "gsp_synth"),
    ("habitual_returner_discovery", "habitual_returner_discovery", "inject_labels"),
]


def verdict(task, res):
    if task == "fd_hard":
        v = res.get("violating_groups")
        return (v == 0), f"violating_groups={v} (pass=0)"
    if task == "correlated_pairs":
        return bool(res.get("pass")), f"n_pairs={res.get('n_pairs')} abs_pearson={res.get('abs_pearson'):.4f} pass={res.get('pass')}"
    if task == "gender_spending_pattern":
        a = res.get("avg_diff")
        return (a is not None and a > 47), f"avg_diff={a:.4f} (pass>47)"
    if task == "gender_spending_pattern_hard":
        a = res.get("avg_diff")
        return (a is not None and a > 13), f"avg_diff={a:.4f} (pass>13)"
    if task == "habitual_returner_discovery":
        c, p = res.get("coverage"), res.get("purity")
        return (abs((c or 0) - 1.0) < 1e-9 and abs((p or 0) - 1.0) < 1e-9), f"coverage={c} purity={p} (pass=1.0/1.0)"
    return False, "?"


def main():
    for task, db_task, kind in JOBS:
        print("=" * 70, flush=True)
        try:
            db = build_db(db_task, kind)
            d, sql = deliverable(task)
            res = run_sql(db, sql)
            ok, detail = verdict(task, res)
            print(f"[RESULT] {task}: {'PASS' if ok else 'FAIL'} | {detail}", flush=True)
            print(f"[RESULT] {task}: trial={d.name}", flush=True)
        except Exception as e:
            print(f"[ERROR] {task}: {type(e).__name__}: {e}", flush=True)
    print("=" * 70 + "\n[VERDICT_SF10 DONE]", flush=True)


if __name__ == "__main__":
    main()
