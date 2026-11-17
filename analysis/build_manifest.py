#!/usr/bin/env python3
"""Index the sf10 trials used for the qualitative trace analysis -> analysis/manifest.tsv.

The trial set is the one in results/sf10_loop_vs_vanilla.png (4 tasks x {DuckDB, PostgreSQL}
x {vanilla, loop} x 3 runs = 48 trials):
- loop    = results/<db>/sf10/<task>/      (cp, hr_v2: old prompt; fd_hard, gsp: new prompt)
- vanilla = results_old/<db>/sf10/<task>/  (results_old is read-only: never write there)

Trials are referenced in place, not copied. One row per trial: task, db, variant, prompt, run id,
verdict, End-to-End / LLM / Tool seconds and LLM steps (from time.txt), and the trial folder.
"""
import csv
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HERE = os.path.dirname(os.path.abspath(__file__))
MODEL = "gpt-5.6-sol"
TASKS = ["fd_hard", "habitual_returner_discovery_v2", "correlated_pairs", "gender_spending_pattern"]
OLD_PROMPT_LOOP = {"correlated_pairs", "habitual_returner_discovery_v2"}
# (db, variant) -> (results folder, folder segment, {task: run ids}); same ids as
# results/plot_sf10_loop_vs_vanilla.py
SETS = {
    ("duck", "vanilla"): ("results_old", "vanilla_cmpr_budg_sf10",
                          {"fd_hard": {13, 14, 15}, "habitual_returner_discovery_v2": {0, 1, 2},
                           "correlated_pairs": {0, 1, 2}, "gender_spending_pattern": {0, 1, 2}}),
    ("duck", "loop"): ("results", "vanilla_cmpr_budg_duckloop_wrap_pool_pertable_sf10",
                       {"fd_hard": {23, 24, 25}, "habitual_returner_discovery_v2": {0, 1, 2},
                        "correlated_pairs": {0, 1, 2}, "gender_spending_pattern": {20, 21, 22}}),
    ("pg", "vanilla"): ("results_old", "vanilla_cmpr_budg_pg_hdd_sf10",
                        {"fd_hard": {3, 4, 5}, "habitual_returner_discovery_v2": {0, 1, 2},
                         "correlated_pairs": {3, 4, 5}, "gender_spending_pattern": {4, 5, 6}}),
    ("pg", "loop"): ("results", "vanilla_cmpr_budg_duckloop_wrap_pool_pertable_pg_hdd_sf10",
                     {"fd_hard": {20, 21, 22}, "habitual_returner_discovery_v2": {0, 1, 2},
                      "correlated_pairs": {0, 1, 2}, "gender_spending_pattern": {20, 21, 22}}),
}
RE_T = {k: re.compile(rf"{k}\s*:\s*([\d.]+)") for k in ("End-to-End", "LLM Total", "Tool Execution", "LLM steps")}
RE_RUN = re.compile(r"_run(\d+)\.jsonl$")


def verdicts(res, db):
    out = {}
    for line in open(os.path.join(ROOT, res, db, "sf10", "verdicts.tsv")):
        if line.strip() and not line.startswith("#"):
            f, v = line.split("\t")[:2]
            out[f] = v.strip().upper()
    return out


rows = []
for (db, variant), (res, seg, ids) in SETS.items():
    V = verdicts(res, db)
    for task in TASKS:
        base = os.path.join(ROOT, res, db, "sf10", task)
        found = []
        for name in sorted(os.listdir(base)):
            if not name.startswith(f"{task}_{seg}_{MODEL}_"):
                continue
            d = os.path.join(base, name)
            rid = next((int(m.group(1)) for f in os.listdir(d) if (m := RE_RUN.search(f))), None)
            if rid not in ids[task]:
                continue
            t = open(os.path.join(d, "time.txt")).read()
            e2e, llm, tool, steps = (RE_T[k].search(t) for k in ("End-to-End", "LLM Total", "Tool Execution", "LLM steps"))
            found.append({
                "task": task, "db": db, "variant": variant,
                "prompt": "-" if variant == "vanilla" else ("old" if task in OLD_PROMPT_LOOP else "new"),
                "run": rid, "verdict": V.get(name, "?"),
                "e2e_s": e2e.group(1), "llm_s": llm.group(1), "tool_s": tool.group(1),
                "llm_steps": steps.group(1) if steps else "",
                "trial_dir": os.path.relpath(d, ROOT),
            })
        if len(found) != len(ids[task]):
            raise SystemExit(f"{db}/{variant}/{task}: expected runs {sorted(ids[task])}, found {[r['run'] for r in found]}")
        rows += sorted(found, key=lambda r: r["run"])

with open(os.path.join(HERE, "manifest.tsv"), "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0]), delimiter="\t")
    w.writeheader()
    w.writerows(rows)
print(f"wrote {len(rows)} trials to analysis/manifest.tsv")
