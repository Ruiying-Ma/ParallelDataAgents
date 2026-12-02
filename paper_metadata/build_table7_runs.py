"""Build paper_metadata/table7_sample_size_runs.tsv: per-run rows of Table 7 (Guide(÷5)=φ0.2, Guide(×5)=φ5).

Guide(default) and vanilla = the T1/T2/T5 sf10 DuckDB rows of main_runs.tsv.
T1/T2 verdicts: results_ablation/sampling_param/<task>/verdicts_ablation.tsv.
T5 verdicts: grade21.py on the full sf10 DuckDB (2026-12-01); the grading dir is gone, verdicts are
transcribed from the sheet tab "Sample size (sf10)" rows 108-140 (also listed below).
"""
import os, sys
ROOT = os.path.expanduser("~/ParallelAgents")
sys.path.insert(0, os.path.join(ROOT, "results_main"))
import compute_metrics as cm

T5_DIR = "parallel_results/trend_diagnosis_a/trials"
T5 = [  # (setting, run, ts, correct, note)
    ("phi0.2", 30, "261201_042004", "FALSE", "no deliverable written"),
    ("phi0.2", 31, "261201_044214", "TRUE", ""),
    ("phi0.2", 38, "261201_044805", "FALSE", "no deliverable written"),
    ("phi0.2", 36, "261201_044816", "TRUE", ""),
    ("phi0.2", 32, "261201_045626", "FALSE", "EP=-0.001, conc=0.999 (< 0.75 / 2.2)"),
    ("phi0.2", 37, "261201_045712", "TRUE", ""),
    ("phi0.2", 39, "261201_050801", "FALSE", "no deliverable written"),
    ("phi0.2", 33, "261201_053102", "FALSE", "trivial predicate ''"),
    ("phi0.2", 34, "261201_055942", "FALSE", "trivial predicate 'FALSE'"),
    ("phi5", 50, "261201_052424", "FALSE", "FROZEN on unanswered con.loop Y/N prompt, no time.txt; counted wrong, excluded from time/cost means"),
    ("phi5", 57, "261201_053451", "TRUE", ""),
    ("phi5", 54, "261201_054033", "TRUE", ""),
    ("phi5", 58, "261201_055409", "TRUE", ""),
    ("phi5", 55, "261201_055932", "TRUE", ""),
    ("phi5", 53, "261201_082840", "TRUE", ""),
    ("phi5", 59, "261201_082847", "TRUE", ""),
]
SIZES = {("T1", "phi0.2"): "20K/2K | 200K/20K rows per table", ("T1", "phi5"): "500K/50K | 5M/500K rows per table",
         ("T2", "phi0.2"): "20K/2K | 200K/20K rows", ("T2", "phi5"): "500K/50K | 5M/500K rows",
         ("T5", "phi0.2"): "650 items/100K | 1450 items/200K", ("T5", "phi5"): "29000 items/2.5M | 54000 items/5M"}

def metrics(path):
    t = os.path.join(path, "time.txt")
    tm = cm.parse_time_txt(t) if os.path.exists(t) else {}
    try:
        cost = round(cm.cost_usd(cm.token_usage(path)), 4)
    except Exception:
        cost = None
    return tm.get("e2e"), tm.get("llm"), tm.get("tool"), cost

rows = []
for tmpl, task in [("T1", "correlated_pairs"), ("T2", "fd_hard")]:
    vf = f"results_ablation/sampling_param/{task}/verdicts_ablation.tsv"
    for line in open(os.path.join(ROOT, vf)):
        if line.startswith("#"):
            continue
        folder, _, verdict, reason = line.rstrip("\n").split("\t")
        setting = "phi0.2" if folder.startswith("div5/") else "phi5"
        rel = f"results_ablation/sampling_param/{task}/{folder}"
        run = reason.split(":")[0].replace("run", "")
        rows.append([tmpl, task, setting, SIZES[(tmpl, setting)], run, os.path.basename(folder), rel,
                     *metrics(os.path.join(ROOT, rel)), verdict, "", vf, reason])
for setting, run, ts, ok, note in T5:
    name = f"trend_diagnosis_a_vanilla_cmpr_budg_duckloop_wrap_pool_pertable_sf10_gpt-5.6-sol_{ts}"
    rel = f"{T5_DIR}/{name}" if run != 50 else f"parallel_results/trend_diagnosis_a/trials_frozen_t5/{name}"
    rows.append(["T5", "trend_diagnosis_a", setting, SIZES[("T5", setting)], run, name, rel,
                 *metrics(os.path.join(ROOT, rel)), ok, "frozen" if run == 50 else "",
                 "sheet 'Sample size (sf10)' (grade21.py, full sf10 DuckDB)", note])
hdr = ["template", "task", "setting", "small|large sample (rows/sub-sample)", "run", "trial_folder", "local_path",
       "e2e_s", "llm_s", "tool_s", "cost_usd", "correct", "status", "verdict_source", "grader_note"]
out = os.path.join(ROOT, "paper_metadata/table7_sample_size_runs.tsv")
with open(out, "w") as f:
    f.write("\t".join(hdr) + "\n")
    for r in rows:
        f.write("\t".join("" if x is None else str(x) for x in r) + "\n")
print(len(rows), "rows ->", out)
