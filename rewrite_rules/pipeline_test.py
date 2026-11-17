"""End-to-end MQO pull-up pipeline test for a single con.loop script.

For one duckloop `con.loop(template, hole=[...])` script this runs, on the SAME sample:

  BASELINE  -- render every candidate query and execute it one-by-one (read-only).
  PIPELINE  -- cluster_shapes.analyze -> pullup.taint_tree -> (per cluster) materialize the
               invariant prefix ONCE via waddle_materialize_pulled, then splice each candidate
               against that prefix via waddle_splice_pulled and read its result.

It then checks the pipeline reproduces the baseline's per-candidate result EXACTLY, and reports a
step-by-step latency breakdown so the prefix-materialization win is visible.

The prefix is materialized into a WRITABLE COPY of the sample (the cached sample is never touched);
the INMEM_PREFIX_PLAN.md read-only-base + attached-scratch layout is intentionally NOT used here --
candidates are simply executed one at a time. Run:

  python pipeline_test.py <script.py> --sample <sample.duckdb> [--ext <waddle.duckdb_extension>]
                          [--mem 24GB] [--threads 4]
"""
import argparse
import json
import math
import os
import shutil
import sys
import time

import duckdb

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cluster_shapes as cs
import pullup

DEFAULT_EXT = os.path.expanduser(
    "~/ParallelAgents/read_unopt_ext/build/release/extension/waddle/waddle.duckdb_extension")


def _key(assign):
    return json.dumps(assign, sort_keys=True)


def _rows_equal(a, b, tol=1e-6):
    """Exact row-set equality, with a relative tolerance for floats (summation-order noise)."""
    if len(a) != len(b):
        return False, "row count"
    for ra, rb in zip(sorted(map(repr, a)), sorted(map(repr, b))):
        if ra != rb:
            break
    else:
        return True, "exact"
    # fall back to positional float-tolerant compare (rows are single-row metrics here)
    if len(a) != len(b):
        return False, "row count"
    for ra, rb in zip(a, b):
        if len(ra) != len(rb):
            return False, "col count"
        for va, vb in zip(ra, rb):
            if isinstance(va, float) or isinstance(vb, float):
                if va is None or vb is None:
                    if va != vb:
                        return False, "null mismatch"
                elif not math.isclose(va, vb, rel_tol=tol, abs_tol=tol):
                    return False, f"float {va} vs {vb}"
            elif va != vb:
                return False, f"value {va!r} vs {vb!r}"
    return True, "within tol"


def run_baseline(sample, template, assigns, cfg):
    con = duckdb.connect(sample, read_only=True, config=cfg)
    out = {}
    t0 = time.perf_counter()
    for a in assigns:
        out[_key(a)] = con.execute(cs.render(template, a)).fetchall()
    dt = time.perf_counter() - t0
    con.close()
    return out, dt


def run_pipeline(work, ext, template, kw, holes, cfg):
    timings = {}
    t = time.perf_counter()
    r = cs.analyze(template, kw, db_path=work)                    # bind + cluster all candidates
    timings["cluster"] = time.perf_counter() - t
    clusters = r["clusters"]

    t = time.perf_counter()
    taints = [pullup.taint_tree(c["plans"], c["assigns"], holes) for c in clusters]
    timings["taint"] = time.perf_counter() - t

    con = duckdb.connect(work, config={**cfg, "allow_unsigned_extensions": "true"})
    con.execute(f"LOAD '{ext}'")

    def read_timing():
        return {p: s for p, s in con.execute("SELECT phase, seconds FROM waddle_timing()").fetchall()}

    read_timing()                                                # reset accumulator

    # materialize the prefix ONCE per cluster (from the representative candidate). A cluster whose
    # prefix is a bare table scan (EMPTY_PREFIX) has no shareable work -> run its candidates directly.
    empty = set()
    t = time.perf_counter()
    for ci, (cl, taint) in enumerate(zip(clusters, taints)):
        rep = cs.render(template, cl["assigns"][0])
        pj = con.execute("SELECT plan FROM waddle_serialize_plan_json(?)", [rep]).fetchone()[0]
        con.execute("SET VARIABLE tj = ?", [json.dumps(taint)])
        con.execute("SET VARIABLE pj = ?", [pj])
        rows, err = con.execute(
            f"SELECT rows, err FROM waddle_materialize_pulled(getvariable('pj'), getvariable('tj'), 'pfx_{ci}')"
        ).fetchone()
        if err and "EMPTY_PREFIX" in err:
            empty.add(ci)
        elif err:
            raise RuntimeError(f"materialize cluster {ci}: {err}")
    timings["materialize"] = time.perf_counter() - t
    timings["mat_phases"] = read_timing()                        # deserialize/pullup/optimize/execute (1 call)
    timings["empty_clusters"] = len(empty)

    # splice each candidate against its cluster's prefix (or run directly for empty-prefix clusters)
    out = {}
    sub = {"serialize": 0.0, "splice": 0.0, "read": 0.0, "direct": 0.0}
    t = time.perf_counter()
    for ci, (cl, taint) in enumerate(zip(clusters, taints)):
        if ci in empty:                                          # no useful prefix -> execute as-is
            for a in cl["assigns"]:
                s = time.perf_counter()
                out[_key(a)] = con.execute(cs.render(template, a)).fetchall()
                sub["direct"] += time.perf_counter() - s
            continue
        con.execute("SET VARIABLE tj = ?", [json.dumps(taint)])
        for a in cl["assigns"]:
            s = time.perf_counter()
            pj = con.execute("SELECT plan FROM waddle_serialize_plan_json(?)",
                             [cs.render(template, a)]).fetchone()[0]
            con.execute("SET VARIABLE pj = ?", [pj])
            sub["serialize"] += time.perf_counter() - s
            s = time.perf_counter()
            rows, err = con.execute(
                "SELECT rows, err FROM waddle_splice_pulled(getvariable('pj'), getvariable('tj'), "
                f"'pfx_{ci}', 'out_tmp')").fetchone()
            sub["splice"] += time.perf_counter() - s
            if err:
                raise RuntimeError(f"splice ({_key(a)}): {err}")
            s = time.perf_counter()
            out[_key(a)] = con.execute("SELECT * FROM out_tmp").fetchall()
            sub["read"] += time.perf_counter() - s
    timings["splice"] = time.perf_counter() - t
    timings["splice_sub"] = sub
    timings["splice_phases"] = read_timing()                     # accumulated across all candidates
    con.close()
    timings["n_clusters"] = len(clusters)
    return out, timings


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("script")
    ap.add_argument("--sample", required=True, help="path to the cached sample .duckdb")
    ap.add_argument("--ext", default=DEFAULT_EXT)
    ap.add_argument("--mem", default="24GB")
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--work", default="/tmp/pipeline_work.duckdb", help="writable copy for the prefix")
    args = ap.parse_args()
    cfg = {"memory_limit": args.mem, "threads": str(args.threads)}

    cap = cs.capture_loop(args.script)
    template, kw = cap["template"], cap["kw"]
    holes = sorted(kw)
    assigns = list(cs.assignments_from_lists(kw, where=cap.get("where"),
                                             distinct=cap.get("distinct", False)))
    print(f"script={os.path.basename(args.script)}  holes={holes}  candidates={len(assigns)}")

    # writable copy for the pipeline's prefix (cache untouched)
    if os.path.exists(args.work):
        os.remove(args.work)
    shutil.copy(args.sample, args.sample + ".__pipe__")  # local copy to avoid cross-fs surprises
    shutil.move(args.sample + ".__pipe__", args.work)

    print("\n== BASELINE (one query per candidate) ==")
    base, base_dt = run_baseline(args.sample, template, assigns, cfg)
    print(f"  baseline total: {base_dt:.3f}s over {len(assigns)} candidates")

    print("\n== PIPELINE (pull-up prefix + splice) ==")
    pipe, tm = run_pipeline(args.work, args.ext, template, kw, holes, cfg)
    pipe_exec = tm["materialize"] + tm["splice"]
    pipe_total = tm["cluster"] + tm["taint"] + pipe_exec
    print(f"  cluster+bind : {tm['cluster']:.3f}s")
    print(f"  taint_tree   : {tm['taint']:.3f}s")
    ss = tm["splice_sub"]
    mp, sp = tm["mat_phases"], tm["splice_phases"]

    def g(d, k):
        return d.get(k, 0.0)

    print(f"  materialize  : {tm['materialize']:.3f}s   ({tm['n_clusters']} cluster(s), "
          f"{tm.get('empty_clusters', 0)} empty-prefix -> run direct, prefix built once)")
    if ss.get("direct", 0):
        print(f"      direct exec (empty-prefix clusters): {ss['direct']:.3f}s")
    print(f"      C++ phases: deserialize {g(mp,'deserialize'):.3f}  pullup {g(mp,'pullup'):.3f}"
          f"  optimize {g(mp,'optimize'):.3f}  EXECUTE {g(mp,'execute'):.3f}")
    print(f"  splice loop  : {tm['splice']:.3f}s   ({len(assigns)} candidates)")
    print(f"      serialize_plan_json (py) : {ss['serialize']:.3f}s")
    print(f"      C++ phases (summed over {len(assigns)}): deserialize {g(sp,'deserialize'):.3f}"
          f"  pullup {g(sp,'pullup'):.3f}  splice_surgery {g(sp,'splice_surgery'):.3f}"
          f"  optimize {g(sp,'optimize'):.3f}  EXECUTE {g(sp,'execute'):.3f}")
    print(f"      read result (py)         : {ss['read']:.3f}s")

    plan_manip = (ss["serialize"] + g(mp, "deserialize") + g(mp, "pullup") + g(mp, "optimize")
                  + g(sp, "deserialize") + g(sp, "pullup") + g(sp, "splice_surgery") + g(sp, "optimize"))
    data_work = g(mp, "execute") + g(sp, "execute")
    print(f"  ============")
    print(f"  PLAN-MANIPULATION overhead (serialize+deserialize+pullup+splice+optimize): {plan_manip:.3f}s")
    print(f"  DATA WORK  (materialize.execute + splice.execute)                        : {data_work:.3f}s")
    print(f"  ---")
    print(f"  exec (mat+splice): {pipe_exec:.3f}s")
    print(f"  total (incl planning): {pipe_total:.3f}s")

    print("\n== CORRECTNESS (pipeline vs baseline, per candidate) ==")
    exact = tol = bad = 0
    bad_examples = []
    for k in base:
        ok, how = _rows_equal(base[k], pipe.get(k, []))
        if not ok:
            bad += 1
            if len(bad_examples) < 5:
                bad_examples.append((k, base[k], pipe.get(k)))
        elif how == "exact":
            exact += 1
        else:
            tol += 1
    print(f"  candidates: {len(base)}   exact={exact}  within-tol={tol}  MISMATCH={bad}")
    for k, b, p in bad_examples:
        print(f"    MISMATCH {k}\n      baseline={b}\n      pipeline={p}")

    print("\n== SUMMARY ==")
    verdict = "PASS" if bad == 0 else "FAIL"
    speed_exec = base_dt / pipe_exec if pipe_exec else float("inf")
    speed_total = base_dt / pipe_total if pipe_total else float("inf")
    print(f"  correctness: {verdict} ({exact} exact, {tol} within-tol, {bad} mismatch)")
    print(f"  baseline {base_dt:.3f}s  vs  pipeline exec {pipe_exec:.3f}s ({speed_exec:.2f}x)"
          f"  / total {pipe_total:.3f}s ({speed_total:.2f}x)")


if __name__ == "__main__":
    main()
