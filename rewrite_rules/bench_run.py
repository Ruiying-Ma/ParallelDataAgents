"""Single-process runner: run given scripts through baseline + ast_rewrite on ONE sample, print
correctness + timing. Used for validation and (via the driver) for cold-cache timed runs.

Usage:
  python bench_run.py --sample <db.sample.duckdb> --scripts <path1,path2,...> [--mem 24GB] [--threads 4]
                      [--method both|baseline|rewrite] [--json <out.json>]
"""
import argparse, contextlib, io, json, sys, time, traceback, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bench_harness as bh


def run_one(sample, script, mem, threads, method):
    cap = bh.capture(script)
    originals = bh.render_all(cap)
    rec = {"script": script, "n_candidates": len(originals), "template": cap["template"]}
    with contextlib.redirect_stdout(io.StringIO()):
        if method in ("both", "baseline"):
            b, tb, db = bh.run_baseline(sample, originals, mem, threads)
            rec["baseline_timing"] = tb
            rec["baseline_discarded"] = len(db)
        if method in ("both", "rewrite"):
            r, tr, dr, prefixes, loops = bh.run_rewrite(sample, originals, mem, threads)
            rec["rewrite_timing"] = tr
            rec["rewrite_discarded"] = len(dr)
            rec["ncuts"] = tr["ncuts"]
            rec["prefixes"] = prefixes
            rec["loops"] = loops
        if method == "both":
            ok, nq, nbad, sb = bh.compare(b, r)
            rec["correct"] = ok
            rec["n_queries"] = nq
            rec["n_mismatch"] = nbad
            rec["mismatch_sample"] = sb
        elif method == "baseline":
            rec["signature"] = bh.signature(b)         # for cross-process correctness compare
        elif method == "rewrite":
            rec["signature"] = bh.signature(r)
    return rec


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", required=True)
    ap.add_argument("--scripts", required=True, help="comma-separated script paths")
    ap.add_argument("--mem", default="24GB")
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--method", default="both", choices=["both", "baseline", "rewrite"])
    ap.add_argument("--json", default=None)
    args = ap.parse_args()
    recs = []
    for script in args.scripts.split(","):
        script = script.strip()
        if not script:
            continue
        try:
            rec = run_one(args.sample, script, args.mem, args.threads, args.method)
        except Exception as e:
            rec = {"script": script, "error": f"{type(e).__name__}: {str(e)[:120]}",
                   "trace": traceback.format_exc()[-400:]}
        recs.append(rec)
        # one-line human summary
        b = rec.get("baseline_timing", {})
        t = rec.get("rewrite_timing", {})
        if "error" in rec:
            print(f"{os.path.basename(rec['script']):10} ERROR {rec['error']}")
        else:
            corr = ("MATCH" if rec.get("correct") else
                    f"MISMATCH {rec.get('n_mismatch')}/{rec.get('n_queries')}") if "correct" in rec else "-"
            print(f"{os.path.basename(rec['script']):10} cands={rec['n_candidates']:5} "
                  f"ncuts={rec.get('ncuts','-')} {corr:14} "
                  f"base_e2e={b.get('e2e',0):7.2f} base_exec={b.get('exec',0):7.2f} | "
                  f"rw_e2e={t.get('e2e',0):7.2f} ast={t.get('ast',{}).get('ast_total',0):5.2f} "
                  f"mat={t.get('materialize_total',0):6.2f} exec={t.get('exec',0):7.2f} "
                  f"rows={list(t.get('prefix_rows',{}).values())}")
    if args.json:
        with open(args.json, "w") as f:
            json.dump(recs, f, indent=1, default=str)


if __name__ == "__main__":
    main()
