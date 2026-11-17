"""test_untangle.py -- run untangle_template (f_B) on the REAL con.loop templates tested in
samples/results.md, and report how many op-type+tree "atomic templates" each sweep splits into.

For each original script it:
  1. captures (template, hole-lists) via cluster_shapes.capture_loop and builds the candidate
     assignments (cluster_shapes.assignments_from_lists) -- the exact per-candidate substitutions;
  2. loads the CATALOG (function categories, views, reserved kw, table->columns) from the script's
     small SAMPLE database (on its worker), needed for aggregate/view detection and for BARE-column
     correlation resolution;
  3. runs untangle_template.partition and prints #candidates -> #clusters (+ per-cluster skeleton).

Scripts + their worker / small sample (from results.md):
  correlated_pairs  24.py 32.py        -> worker4  (db.sample.duckdb__r0.001_min1000_max50000)
  fd_hard           36.py 48.py 60.py 52.py -> worker1 (same wrap_pool small sample)
  gender_spending   26.py 26_test.py   -> worker5  (db.sample.pertable100k.rep0.duckdb)

Usage:
  # locally (built-in catalog only; fine when no hole needs bare-column correlation):
  python test_untangle.py
  # with a real sample DB for the catalog (run on the worker, or point at a local copy):
  python test_untangle.py --task fd_hard --sample /path/to/db.sample....duckdb
"""
import argparse
import itertools
import os
import sys

import duckdb

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cluster_shapes as cs
import untangle_template as ut

SAMPLES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "samples")

# (task, script relative to samples/) -- the ORIGINAL sweeps (not the *_rewrite_*).
CP = "correlated_pairs/correlated_pairs_vanilla_cmpr_budg_duckloop_wrap_pool_sf100_gpt-5.6-sol_260822_002725"
FD = "fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_185510"
FD2 = "fd_hard/fd_hard_vanilla_cmpr_budg_duckloop_wrap_pool_noprefix_sf100_gpt-5.6-sol_260904_021356"
GSP = "gender_spending_pattern/gender_spending_pattern_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_noprefix_sf100_gpt-5.6-sol_260904_194000"

SCRIPTS = [
    ("correlated_pairs", "worker4", f"{CP}/24.py"),
    ("correlated_pairs", "worker4", f"{CP}/32.py"),
    ("fd_hard",          "worker1", f"{FD}/36.py"),
    ("fd_hard",          "worker1", f"{FD}/48.py"),
    ("fd_hard",          "worker1", f"{FD}/60.py"),
    ("fd_hard",          "worker1", f"{FD2}/52.py"),
    ("gender_spending",  "worker5", f"{GSP}/26.py"),
    ("gender_spending",  "worker5", f"{GSP}/26_test.py"),
]


def load_catalog(sample_path=None, catalog_json=None):
    """(func_cat, expandable, reserved, table_columns) from, in priority order:
      - a JSON file dumped by dump_catalog.py on a worker (--catalog-json), or
      - a live sample DB opened read-only (--sample), or
      - an in-memory connection (built-ins; empty views/columns)."""
    if catalog_json and os.path.exists(catalog_json):
        import json
        with open(catalog_json) as f:
            d = json.load(f)
        cat = (dict(d["func_cat"]),
               frozenset(d["expandable"]),
               frozenset(d["reserved"]),
               {k: frozenset(v) for k, v in d["table_columns"].items()})
        return cat, f"catalog-json:{catalog_json}"
    if sample_path and os.path.exists(sample_path):
        con = duckdb.connect(sample_path, read_only=True)
        src = sample_path
    else:
        con = duckdb.connect()
        src = "<in-memory built-ins>"
    cat = (ut.load_func_categories(con), ut.load_expandable_relations(con),
           ut.load_reserved_keywords(con), ut.load_table_columns(con))
    return cat, src


def analyze(task, worker, script, catalog, crosscheck=False):
    fc, ex, rs, tc = catalog
    cap = cs.capture_loop(script)
    tmpl, kw = cap["template"], cap["kw"]                    # kw: hole -> list of per-hole values
    scopes = ut.analyze_template(tmpl)                       # scope stays at the TEMPLATE level
    # which holes could ever be correlated (sit in a correlatable subquery)?
    corr_holes = [h for h, sc in scopes.items() if sc[1] or sc[3]]  # outer aliases/tables non-empty

    # FAST per-hole clustering: O(sum of hole sizes), no cartesian product of instantiated queries.
    per_hole = ut.cluster_holes(script, kw, func_cat=fc, expandable=ex, reserved=rs,
                                scopes=scopes, table_columns=tc)
    n_buckets = ut.num_atomic_templates(per_hole)           # EXACT #atomic templates
    prod = 1
    for vals in kw.values():
        prod *= len(vals)                                   # raw product = #combinations if independent
    filtered = bool(cap.get("where")) or bool(cap.get("distinct"))

    name = os.path.basename(script)
    print(f"\n### {task}/{name}  (worker {worker})")
    cand = f"candidates<={prod}(product; cross-hole filter)" if filtered else f"candidates={prod}"
    print(f"    holes={list(kw)}  {cand}  work(sum)={sum(len(v) for v in kw.values())}"
          f"  -> {n_buckets} atomic template(s)"
          + (f"   correlatable holes={corr_holes}" if corr_holes else ""))
    # per-hole breakdown
    for h, buckets in per_hole.items():
        parts = ", ".join(f"{sig}(x{len(v)})" for sig, v in sorted(buckets.items()))
        print(f"      hole {h!r}: {len(buckets)} class(es) -> {parts[:130]}")
    # composed atomic templates (cartesian product of per-hole classes)
    for key, members in ut.compose_buckets(script, per_hole):
        sig = "  ".join(f"{h}={s}" for h, s in key[1])
        size = 1
        for v in members.values():
            size *= len(v)
        pref = "<=" if filtered else "n="
        print(f"      {pref}{size:4d}  {sig[:150]}")

    if crosscheck:                                          # verify fast == slow (product) method
        assigns = list(cs.assignments_from_lists(kw, where=cap.get("where"),
                                                 distinct=cap.get("distinct", False)))
        slow = ut.partition(script, assigns, func_cat=fc, expandable=ex, reserved=rs,
                            scopes=scopes, table_columns=tc)
        ok = len(slow) == n_buckets
        print(f"      [crosscheck] slow #buckets={len(slow)}  fast #buckets={n_buckets}  "
              f"{'OK' if ok else 'MISMATCH'}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", help="only this task")
    ap.add_argument("--sample", help="sample DB path for the catalog (else in-memory built-ins)")
    ap.add_argument("--catalog-json", help="catalog JSON from dump_catalog.py (takes precedence)")
    ap.add_argument("--crosscheck", action="store_true",
                    help="also run the slow product method and assert it gives the same #buckets")
    args = ap.parse_args()
    catalog, src = load_catalog(args.sample, args.catalog_json)
    print(f"catalog source: {src}")
    for task, worker, rel in SCRIPTS:
        if args.task and task != args.task:
            continue
        script = os.path.join(SAMPLES, rel)
        if not os.path.exists(script):
            print(f"\n### {task}/{os.path.basename(rel)}  -- MISSING ({script})")
            continue
        try:
            analyze(task, worker, script, catalog, crosscheck=args.crosscheck)
        except Exception as e:
            import traceback
            print(f"\n### {task}/{os.path.basename(rel)}  -- ERROR: {type(e).__name__}: {str(e)[:80]}")


if __name__ == "__main__":
    main()
