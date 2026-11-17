#!/usr/bin/env python3
"""Classify the data queries the sf10 VANILLA agents ran (method A replay, analysis/replay_out/) by how they
batch hypotheses, and save the FUSED ones.

Every statement that completed on the warehouse and is labelled `data` (count_vanilla_queries.label: not
metadata / control / EXPLAIN / in-memory / validation) falls in exactly one class:

  union    a top-level UNION [ALL] of >= 2 branches (several hypotheses stacked as rows)
  fused    ONE query that evaluates several hypotheses in a single pass over the data -- at least one of:
             - the same aggregate function applied to >= MIN_FUSE distinct arguments
               (count(DISTINCT a), count(DISTINCT b), count(DISTINCT c) ...; corr(x,y), corr(x,z) ...),
             - >= MIN_FUSE aggregates with distinct FILTER (WHERE ...) conditions,
             - >= MIN_FUSE aggregates over distinct CASE WHEN conditions (conditional-aggregate pivots),
             - GROUPING SETS / CUBE / ROLLUP
  single   everything else (one hypothesis per query; run one by one)

Writes results_main/vanilla_fused_queries/: one .sql per fused statement (header comment = trial, process,
statement index, rule that fired), index.tsv, and README.md with the counts per class.
Usage: python analysis/extract_fused_queries.py
"""
import collections
import glob
import json
import os
import re
import shutil
import sys

import sqlglot
from sqlglot import exp

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from count_loop_queries import ENGINE_NAME, RM, TASK_SHORT  # noqa: E402
from count_vanilla_queries import _norm, label, split_sql, union_branches  # noqa: E402
from replay_vanilla_queries import OUT_DIR, statements  # noqa: E402

OUT = os.path.join(RM, "vanilla_fused_queries")
MIN_FUSE = 3


def agg_nodes(tree):
    return [n for n in tree.find_all(exp.AggFunc)]


def fused_reason(sql, dialect):
    try:
        tree = sqlglot.parse_one(sql, read=dialect)
    except Exception:
        return None, "unparsed"
    if tree is None:
        return None, "unparsed"
    if tree.find(exp.GroupingSets) or tree.find(exp.Cube) or tree.find(exp.Rollup):
        return "grouping sets / cube / rollup", None
    by_fn = collections.defaultdict(set)
    filters, cases = set(), set()
    for f in tree.find_all(exp.Filter):   # agg(...) FILTER (WHERE cond)
        filters.add(f.expression.sql(dialect=dialect) if f.expression else "")
    for a in agg_nodes(tree):
        args = a.sql(dialect=dialect)
        by_fn[a.key].add(args)
        for c in a.find_all(exp.Case):
            cases.add(c.sql(dialect=dialect))
    reasons = []
    top = max(by_fn.items(), key=lambda kv: len(kv[1]), default=(None, set()))
    if len(top[1]) >= MIN_FUSE:
        reasons.append(f"{top[0]}() over {len(top[1])} distinct arguments")
    if len(filters) >= MIN_FUSE:
        reasons.append(f"{len(filters)} distinct FILTER conditions")
    if len(cases) >= MIN_FUSE:
        reasons.append(f"{len(cases)} distinct CASE-WHEN aggregates")
    return ("; ".join(reasons) or None), None


def main():
    if os.path.isdir(OUT):
        shutil.rmtree(OUT)
    os.makedirs(OUT)
    counts = collections.Counter()
    per_setting = collections.defaultdict(collections.Counter)
    rows = []
    seen = {}
    for f in sorted(glob.glob(os.path.join(OUT_DIR, "*.json"))):
        R = json.load(open(f))
        hits = glob.glob(os.path.join(RM, "*", "sf10", "*", R["trial"]))
        if not hits:
            continue
        trial = hits[0]
        engine, _, task, _ = trial.split(os.sep)[-4:]
        run = next(int(m.group(1)) for x in os.listdir(trial) if (m := re.search(r"_run(\d+)\.jsonl$", x)))
        base = os.path.join(trial, "work") if os.path.isdir(os.path.join(trial, "work")) else trial
        sql_files = {_norm(open(x).read()) for x in glob.glob(os.path.join(base, "*.sql"))}
        dialect = "duckdb" if engine == "duck" else "postgres"
        key = (ENGINE_NAME[engine], TASK_SHORT[task])
        for o, P in R["procs"].items():
            for si, s in enumerate(statements(P)):
                if s["status"] != "ok":
                    continue
                for q in split_sql(s["sql"]) or [s["sql"]]:
                    if label(q, s["db"], sql_files) != "data":
                        continue
                    if union_branches(q) > 1:
                        cls, why = "union", f"{union_branches(q)} UNION branches"
                    else:
                        why, err = fused_reason(q, dialect)
                        cls = "fused" if why else "single"
                    counts[cls] += s["n"]
                    per_setting[key][cls] += s["n"]
                    if cls != "fused":
                        continue
                    norm = " ".join(q.split())
                    if norm in seen:   # the same fused query run again (re-run of a script): count, save once
                        seen[norm]["runs"] += s["n"]
                        continue
                    name = f"{key[0].lower()}_{key[1]}_run{run}_p{o}_s{si}.sql"
                    hdr = (f"-- trial: {os.path.relpath(trial, RM)}\n-- engine: {key[0]}  task: {key[1]}  run: {run}  "
                           f"process: {o}  statement: {si}\n-- fused because: {why}\n")
                    open(os.path.join(OUT, name), "w").write(hdr + q.strip() + "\n")
                    seen[norm] = {"file": name, "engine": key[0], "task": key[1], "run": run, "proc": o,
                                  "why": why, "runs": s["n"], "chars": len(q)}
                    rows.append(seen[norm])
    with open(os.path.join(OUT, "index.tsv"), "w") as fo:
        fo.write("file\tengine\ttask\trun\tprocess\ttimes_run\tchars\tfused_because\n")
        for r in rows:
            fo.write(f"{r['file']}\t{r['engine']}\t{r['task']}\t{r['run']}\t{r['proc']}\t{r['runs']}\t{r['chars']}\t{r['why']}\n")
    L = ["# Fused queries written by the sf10 vanilla agents", "",
         "Generated by `analysis/extract_fused_queries.py` from the method-A replay (`analysis/replay_out/`): every data "
         "statement that completed on the warehouse in the vanilla trials of `results_main/{duck,pg}/sf10/`, classified as",
         "- **single**: one hypothesis per query (run one by one);",
         "- **union**: a top-level `UNION [ALL]` of several queries;",
         f"- **fused**: one query that evaluates several hypotheses in one pass: the same aggregate over >= {MIN_FUSE} "
         f"distinct arguments, >= {MIN_FUSE} distinct `FILTER` conditions, >= {MIN_FUSE} distinct `CASE WHEN` aggregates, "
         "or `GROUPING SETS` / `CUBE` / `ROLLUP`.", "",
         f"One `.sql` file per distinct fused statement ({len(rows)} files; a statement re-run by a later script is saved "
         "once, `times_run` in `index.tsv`).", "",
         "| db | task | single | union | fused | fused distinct files |", "|---|---|---|---|---|---|"]
    order = {k: i for i, k in enumerate(TASK_SHORT.values())}
    for (e, t) in sorted(per_setting, key=lambda k: (k[0], order[k[1]])):
        c = per_setting[(e, t)]
        L.append(f"| {e} | {t} | {c['single']:,} | {c['union']:,} | {c['fused']:,} "
                 f"| {sum(1 for r in rows if r['engine'] == e and r['task'] == t)} |")
    L.append(f"| **all** | | {counts['single']:,} | {counts['union']:,} | {counts['fused']:,} | {len(rows)} |")
    open(os.path.join(OUT, "README.md"), "w").write("\n".join(L) + "\n")
    print("\n".join(L))


if __name__ == "__main__":
    main()
