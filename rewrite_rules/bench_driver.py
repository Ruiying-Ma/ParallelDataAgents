"""Cold-cache benchmark driver (runs ON a worker).

Per script: run 1 = 2-method x {small,large} in FRESH cold-cache subprocesses, check correctness
(baseline vs rewrite result signatures). If correct, do 2 more runs (latency only); if incorrect,
record and move on. Writes latency.jsonl, templates.txt (template + ast_rewrite output), summary.md.

Each timed run drops the OS page cache (sync + drop_caches) and spawns a fresh `bench_run.py`.

Usage:
  python bench_driver.py --task fd_hard --small <db.sample.duckdb> --large <db.sample.large.duckdb>
     --scripts "p1,p2,..." --out-dir out_fd_hard [--mem 24GB] [--threads 4] [--runs 3] [--py <python>]
"""
import argparse, json, os, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))


def drop_cache():
    subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null 2>&1",
                   shell=True)


def cold_run(py, sample, script, method, mem, threads):
    """One fresh cold-cache subprocess -> the bench_run record dict."""
    drop_cache()
    fd, tmp = tempfile.mkstemp(suffix=".json"); os.close(fd)
    try:
        subprocess.run([py, os.path.join(HERE, "bench_run.py"),
                        "--sample", sample, "--scripts", script, "--method", method,
                        "--mem", mem, "--threads", str(threads), "--json", tmp],
                       cwd=HERE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=3600)
        return json.load(open(tmp))[0]
    except Exception as e:
        return {"script": script, "error": f"driver: {type(e).__name__}: {str(e)[:80]}"}
    finally:
        try: os.remove(tmp)
        except OSError: pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", required=True)
    ap.add_argument("--small", required=True)
    ap.add_argument("--large", default=None)
    ap.add_argument("--scripts", required=True)
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--mem", default="24GB")
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--py", default=sys.executable)
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)
    samples = [("small", args.small)]
    if args.large:
        samples.append(("large", args.large))
    jsonl = open(os.path.join(args.out_dir, "latency.jsonl"), "w")
    templates = open(os.path.join(args.out_dir, "templates.txt"), "w")
    summ = open(os.path.join(args.out_dir, "summary.md"), "w")
    summ.write(f"# {args.task} — ast_rewrite benchmark (mem={args.mem}, threads={args.threads}, "
               f"cold cache, {args.runs} runs)\n\n"
               "| script | cands | cuts | correct | sample | base e2e | base exec | "
               "rw e2e | ast | mat | rw exec | speedup(exec) |\n"
               "|---|---|---|---|---|---|---|---|---|---|---|---|\n")

    scripts = [s.strip() for s in args.scripts.split(",") if s.strip()]
    for script in scripts:
        name = os.path.basename(script)
        print(f"\n=== {name} ===", flush=True)
        rec = {"task": args.task, "script": script, "runs": {}}
        # ---- run 1 (with correctness) ----
        meta_captured = False
        correct = {}
        for sname, spath in samples:
            rec["runs"].setdefault(sname, {"baseline": [], "rewrite": []})
            rb = cold_run(args.py, spath, script, "baseline", args.mem, args.threads)
            rr = cold_run(args.py, spath, script, "rewrite", args.mem, args.threads)
            if "error" in rb or "error" in rr:
                rec["error"] = rb.get("error") or rr.get("error")
                correct[sname] = None
                continue
            rec["runs"][sname]["baseline"].append(rb.get("baseline_timing"))
            rec["runs"][sname]["rewrite"].append(rr.get("rewrite_timing"))
            correct[sname] = (rb.get("signature") == rr.get("signature"))
            if not meta_captured:
                rec["n_candidates"] = rr.get("n_candidates")
                rec["ncuts"] = rr.get("ncuts")
                rec["template"] = rr.get("template")
                rec["prefixes"] = rr.get("prefixes")
                rec["loops0"] = (rr.get("loops") or [None])[0]
                meta_captured = True
        rec["correct"] = correct
        allcorrect = all(v is True for v in correct.values()) and "error" not in rec
        # ---- runs 2..N (latency only) if correct ----
        if allcorrect:
            for _ in range(2, args.runs + 1):
                for sname, spath in samples:
                    rb = cold_run(args.py, spath, script, "baseline", args.mem, args.threads)
                    rr = cold_run(args.py, spath, script, "rewrite", args.mem, args.threads)
                    if "error" not in rb:
                        rec["runs"][sname]["baseline"].append(rb.get("baseline_timing"))
                    if "error" not in rr:
                        rec["runs"][sname]["rewrite"].append(rr.get("rewrite_timing"))
        jsonl.write(json.dumps(rec, default=str) + "\n"); jsonl.flush()

        # ---- templates.txt ----
        templates.write("=" * 90 + f"\n{name}   (candidates={rec.get('n_candidates')}, "
                        f"cuts={rec.get('ncuts')}, correct={correct})\n" + "=" * 90 + "\n")
        templates.write("--- ORIGINAL TEMPLATE ---\n" + (rec.get("template") or "").strip() + "\n\n")
        for u, s in (rec.get("prefixes") or {}).items():
            templates.write(f"[PREFIX {u}]\n{s}\n\n")
        templates.write("[LOOP query, candidate 0]\n" + str(rec.get("loops0")) + "\n\n")
        templates.flush()

        # ---- summary rows (avg of runs) ----
        def avg(lst, path):
            vals = [d for d in lst if isinstance(d, dict)]
            xs = []
            for d in vals:
                cur = d
                for p in path:
                    cur = cur.get(p, {}) if isinstance(cur, dict) else 0
                if isinstance(cur, (int, float)):
                    xs.append(cur)
            return sum(xs) / len(xs) if xs else 0.0
        if "error" in rec:
            summ.write(f"| {name} | | | ERROR | | | | | | | | {rec['error'][:40]} |\n")
        else:
            for sname, _ in samples:
                b = rec["runs"][sname]["baseline"]; r = rec["runs"][sname]["rewrite"]
                be, bx = avg(b, ["e2e"]), avg(b, ["exec"])
                re_, ast, mat, rx = avg(r, ["e2e"]), avg(r, ["ast", "ast_total"]), avg(r, ["materialize_total"]), avg(r, ["exec"])
                sp = (bx / rx) if rx else 0.0
                summ.write(f"| {name} | {rec.get('n_candidates')} | {rec.get('ncuts')} | "
                           f"{correct.get(sname)} | {sname} | {be:.2f} | {bx:.2f} | {re_:.2f} | "
                           f"{ast:.2f} | {mat:.2f} | {rx:.2f} | {sp:.2f}x |\n")
        summ.flush()
        print(f"    correct={correct} candidates={rec.get('n_candidates')} cuts={rec.get('ncuts')}", flush=True)

    jsonl.close(); templates.close(); summ.close()
    print(f"\nDONE -> {args.out_dir}/ (latency.jsonl, templates.txt, summary.md)")


if __name__ == "__main__":
    main()
