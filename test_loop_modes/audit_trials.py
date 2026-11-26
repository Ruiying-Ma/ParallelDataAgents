"""Audit finished loop-mode trials (wrap_pool_pertable_v1/_v2/_v3): pull every duckloop
output block from raw_trace.jsonl and check it against the mode's expected behavior.

usage: python test_loop_modes/audit_trials.py <trial_dir>...   (writes <trial>/audit_blocks.txt)
"""
import glob, json, re, sys
from pathlib import Path

COMMON_BAD = {r"\bkilled\b": "kill column/report", r"discarded for running longer": "kill report",
              r'File "[^"]*/duckloop/': "duckloop traceback"}
BAD = {
    "v1": {r"\[Y/N\]": "prompt", r"Estimated (query )?results": "estimate text", r"larger sample": "larger tier",
           r"small samples": "small tier", r"Elapsed on the estimation": "estimate timing", r"estimated at": "time estimate"},
    "v2": {r"Proceed with the rest of the estimation pass": "first-batch stop", r"Estimated results for the first batch": "first-batch stop",
           r"Finishing the remaining": "first-batch stop"},
    "v3": {r"Proceed with the rest of the estimation pass": "rest-of-small prompt", r"Finishing the remaining": "rest-of-small prompt",
           r"Estimated results for all \d+ queries": "full small pass", r"For the top-1 query, the standard deviation across 5 small": "small stddev at stop",
           r"top_k=": "trimming"},
}

def blocks(trace):
    calls, out = {}, []
    for line in open(trace):
        o = json.loads(line); p = o.get("payload") if isinstance(o.get("payload"), dict) else {}
        if p.get("type") == "function_call":
            calls[p.get("call_id")] = p.get("arguments", "")
        elif p.get("type") == "function_call_output":
            txt = p.get("output", "")
            if isinstance(txt, dict): txt = json.dumps(txt)
            try: txt = json.loads(txt).get("output", txt)
            except Exception: pass
            if re.search(r"Running all \d+ queries|Estimating the sweep|Query results on the full data|Estimated query results|Results over|\[Y/N\]|standard deviation across", str(txt)):
                out.append((calls.get(p.get("call_id"), ""), str(txt)))
    return out

def audit(T):
    T = Path(T); mode = (T / ".duckloop_mode").read_text().strip()
    sizes = {Path(f).name.replace(".duckdb.sizes.json", ""): json.load(open(f))
             for f in glob.glob(str(T / "work/.sample/*.sizes.json"))}
    tiers = {n: max(s["sample"].items(), key=lambda kv: s["full"].get(kv[0], 0)) for n, s in sizes.items()}
    bl = blocks(T / "raw_trace.jsonl"); alltxt = "\n".join(t for _, t in bl)
    issues = []
    for pat, what in {**COMMON_BAD, **BAD[mode]}.items():
        n = len(re.findall(pat, alltxt))
        if n: issues.append(f"{what} x{n} ({pat})")
    stats = {
        "loop_calls": len(re.findall(r"Running all \d+ queries on the sample|Estimating the sweep on a sample", alltxt)),
        "loop_results": len(re.findall(r"Results over (the|a larger) sample", alltxt)),
        "exec_full": len(re.findall(r"Query results on the full data", alltxt)),
        "exec_sample": len(re.findall(r"Estimated query results \(estimated on a sample\)", alltxt)),
        "prompts": len(re.findall(r"\[Y/N\]", alltxt)),
        "declined": len(re.findall(r"Not proceeding|Stopping after the first batch", alltxt)),
        "stddev": len(re.findall(r"standard deviation across 5", alltxt)),
        "spill": len(re.findall(r"would spill to disk", alltxt)),
        "tracebacks": len(re.findall(r"Traceback \(most recent call last\)", alltxt)),
    }
    # v1: every "Running all N" must finish N/N; v3: first batch "(8 of N)" must match "Running all N ... larger"
    for t in [t for _, t in bl]:
        if mode == "v1":
            for n in re.findall(r"Running all (\d+) queries on the sample", t):
                if not re.search(rf"\b{n}/{n}\b", t): issues.append(f"v1 sweep of {n} without {n}/{n} progress row")
        if mode == "v3":
            fb = re.findall(r"first batch \((\d+) of (\d+) queries\)", t); big = re.findall(r"Running all (\d+) queries on a larger sample is estimated", t)
            for (_, n), m in zip(fb, big):
                if n != m: issues.append(f"v3 first batch of {n} but larger-sample prompt for {m}")
    with open(T / "audit_blocks.txt", "w") as f:
        for i, (cmd, t) in enumerate(bl):
            f.write(f"\n===== block {i} =====\n--- call ---\n{cmd[:1500]}\n--- output ---\n{t}\n")
    tt = (T / "time.txt").read_text() if (T / "time.txt").exists() else ""
    e2e = re.search(r"End-to-End\s*:\s*([\d.]+)s", tt); tool = re.search(r"Tool Execution\s*:\s*([\d.]+)s", tt)
    run = re.search(r"_run(\d+)\.jsonl", " ".join(p.name for p in T.glob("*.jsonl")))
    return mode, run.group(1) if run else "?", tiers, stats, issues, e2e and e2e.group(1), tool and tool.group(1)

for T in sys.argv[1:]:
    mode, run, tiers, st, iss, e2e, tool = audit(T)
    task = Path(T).name.split("_vanilla_")[0]
    print(f"{task:34s} {mode} run{run} e2e={e2e} tool={tool} tiers={ {k: v[1] for k, v in tiers.items()} }")
    print(f"    {st}")
    print(f"    ISSUES: {iss if iss else 'none'}")
