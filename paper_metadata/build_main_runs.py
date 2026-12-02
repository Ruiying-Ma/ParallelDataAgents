"""Build paper_metadata/main_runs.tsv: one row per run of the paper's main experiment (Sec. 7.3).

1,760 runs = 11 tasks x sf{10,20,40,80} x {DuckDB, PostgreSQL} x {vanilla, Guide} x 10.
Sources: sf10-40 verdicts in results_main_aug_aug/verdicts{,_R_tab_regraded}.tsv,
sf80 verdicts in each trial's verdict.json, times from each trial's time.txt,
cost = results_main/compute_metrics.cost_usd(token_usage(trial)).
"""
import json, os, re, sys
ROOT = os.path.expanduser("~/ParallelAgents")
sys.path.insert(0, os.path.join(ROOT, "results_main"))
import compute_metrics as cm

TEMPLATE = {"correlated_pairs": "T1", "correlated_pairs_v2": "T1(v2)", "fd_hard": "T2", "fd_hard_a": "T2(a)",
            "gender_spending_pattern": "T3", "gender_spending_pattern_b": "T3(b)", "gender_spending_pattern_c": "T3(c)",
            "habitual_returner_discovery_v2": "T4", "habitual_returner_discovery_v2_v1": "T4(v1)",
            "trend_diagnosis_a": "T5", "trend_diagnosis_a_c": "T5(c)"}
NAME_RE = re.compile(r"^(?P<task>.+?)_vanilla_cmpr_budg_(?P<loop>duckloop_wrap_pool_pertable_)?(?P<pg>pg_hdd_)?sf(?P<sf>\d+)_gpt-5\.6-sol_(\d{6}_\d{6}|run\d+_killed)$")
# Preferred local copy when a trial folder exists in several places (first match wins).
PREF = ["/parallel_results/", "/results_main_aug_aug/", "/analysis/runned_candidates", "/results_", "/mig_archive/"]

def locate(index, name):
    paths = index.get(name, [])
    for p in PREF:
        for q in paths:
            if p in q:
                return q, len(paths)
    return (paths[0] if paths else ""), len(paths)

def main(dirs_tsv, sf80_list, killed_tsv, out):
    index = {}
    for line in open(dirs_tsv):
        n, h = line.rstrip("\n").split("\t")
        if NAME_RE.match(n):
            index.setdefault(n, []).append(os.path.join(h, n))
    rows = {}
    for f, vcol, ecol in [("verdicts_R_tab_regraded.tsv", 5, 7), ("verdicts.tsv", 5, 6)]:
        for line in open(os.path.join(ROOT, "results_main_aug_aug", f)):
            if line.startswith("#") or line.startswith("folder"):
                continue
            c = line.rstrip("\n").split("\t")
            rows[c[0]] = {"correct": c[vcol], "grader_note": c[-1], "verdict_src": "results_main_aug_aug/" + f}
    for n in open(sf80_list).read().split():
        rows[n] = {"correct": None, "grader_note": "", "verdict_src": "verdict.json (in trial folder)"}
    out_rows = []
    for n, r in rows.items():
        m = NAME_RE.match(n)
        if not m:
            print("skip (name not parsed):", n); continue
        task, sf = m["task"], int(m["sf"])
        if task not in TEMPLATE:
            continue
        path, ncopies = locate(index, n)
        t = cm.parse_time_txt(os.path.join(path, "time.txt")) if path and os.path.exists(os.path.join(path, "time.txt")) else {}
        e2e, llm, tool = (t.get(k) for k in ("e2e", "llm", "tool")) if t else (None, None, None)
        if r["correct"] is None and path:
            v = json.load(open(os.path.join(path, "verdict.json")))
            r["correct"] = "TRUE" if v["correct"] else "FALSE"
            r["grader_note"] = v.get("grader_detail", "")
        try:
            cost = round(cm.cost_usd(cm.token_usage(path)), 4) if path else None
        except Exception:
            cost = None
        status = "killed_2h" if n.endswith("_killed") else ("oom_killed_no_time_txt" if path and not t else ("over_2h_no_kill_limit_yet" if e2e and e2e > 7200 else ""))
        out_rows.append([TEMPLATE[task], task, "PostgreSQL" if m["pg"] else "DuckDB", sf,
                         "Guide" if m["loop"] else "vanilla", n, path.replace(os.path.expanduser("~"), "~"), ncopies,
                         e2e, llm, tool, cost, r["correct"], status, r["verdict_src"], r["grader_note"].replace("\t", " ")[:200]])
    for line in open(killed_tsv):
        task, db, sf, rid, log = line.rstrip("\n").split("\t")
        out_rows.append([TEMPLATE[task], task, db, int(sf), "vanilla", f"(killed, no folder) run{rid}", "", 0,
                         7200.0, None, None, None, "FALSE", "killed_2h", "queue log: " + log, "TIMEOUT after 2h (rc=124)"])
    out_rows.sort(key=lambda r: (r[1], r[3], r[2], r[4], r[5]))
    hdr = ["template", "task", "db", "sf", "agent", "trial_folder", "local_path", "n_local_copies",
           "e2e_s", "llm_s", "tool_s", "cost_usd", "correct", "status", "verdict_source", "grader_note"]
    with open(out, "w") as f:
        f.write("\t".join(hdr) + "\n")
        for r in out_rows:
            f.write("\t".join("" if x is None else str(x) for x in r) + "\n")
    print(len(out_rows), "rows ->", out)

if __name__ == "__main__":
    main(*sys.argv[1:5])
