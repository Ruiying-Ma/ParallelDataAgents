#!/usr/bin/env python3
"""Freeze the queries of the sampled con.loop calls for the parallel-vs-batch experiment.

Calls: the first CALLS_PER_SETTING (3) of each (db, task)'s seed-0 draw (the same draw as
results_main/abl/loop_calls/, sample_loop_calls.py). For each, script.py is re-run against a capture mock
(no database): at con.loop it renders the queries with the trial's own _render.py (template x placeholder
lists, filtered by where / distinct) and saves them. top_k / top_p / order_by are recorded but not used.

Writes results_main/abl/parallel_vs_batch/calls/<call>/queries.json:
  {prefix, template, parts: [N rendered queries], sql_params, n_printed, ...}
and calls.json (the list, with the trial path whose duckloop / pgloop code the runner reuses).
"""
import csv
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from count_loop_queries import MOCK_SRC, RM, programs  # noqa: E402

CALLS_PER_SETTING = 3
DEFAULT_SRC = SRC = os.path.join(RM, "abl", "loop_calls")
OUT = os.path.join(RM, "abl", "parallel_vs_batch", "calls")

CAPTURE = MOCK_SRC.replace(
    '''        rec = {"dep": _used[0]}''',
    '''        rec = {"dep": _used[0]}
        out = _r._render_parts(template, where=where, distinct=distinct, **kwargs)
        rec.update(template=template, prefix=prefix or "", parts=list(out[0]),
                   sql_params={k: repr(v) for k, v in out[1].items()},
                   top_k=repr(top_k), top_p=repr(top_p), order_by=repr(order_by), distinct=distinct)
        with open(os.environ["MOCK_OUT"], "a") as f:
            f.write(json.dumps(rec) + "\\n")
        raise SystemExit(0)''')
assert CAPTURE != MOCK_SRC


# A file the program reads that the trace never shows being written: rebuilt from the call's own output.
# duckdb_cp_run1_call1 reads the table list from a schema CSV; its 24 tables are printed in output.txt.
EXTRA_FILES = {
    "duckdb_cp_run1_call1": {"053951.csv": "table_name\n" + "\n".join(
        ["client", "client_location", "client_profile", "mail_order", "mail_return", "online_order",
         "online_return", "pos_return", "pos_transaction", "product", "stock_level", "clock", "calendar",
         "catalog_spread", "household_profile", "campaign", "site_page", "outlet", "return_reason",
         "web_property", "support_center", "delivery_method", "income_tier", "depot"]) + "\n"},
}


def argv_of(meta):
    """The command-line arguments the program got in the trace (python <file>.py ARGS)."""
    for item in programs(meta["cmd"], ""):
        if len(item) > 2 and item[1] == "__FILE__" and item[2]:
            return list(item[2])
    return []


def main():
    if SRC != DEFAULT_SRC:   # every call saved in SRC (e.g. loop_calls_n100/)
        import glob as _g
        picked = []
        for f in sorted(_g.glob(os.path.join(SRC, "*", "meta.json"))):
            m = json.load(open(f))
            picked.append(((m["engine"], m["task"]), {"run": str(m["run"]), "call": str(m["call"])}))
        return extract(picked)
    rows = list(csv.DictReader(open(os.path.join(RM, "loop_query_counts_loops.tsv")), delimiter="\t"))
    elig = {}
    for r in rows:
        if r["status"] != "error":
            elig.setdefault((r["engine"], r["task"]), []).append(r)
    rng = random.Random(0)
    picked = []
    for key in sorted(elig):
        picked += [(key, r) for r in rng.sample(elig[key], min(10, len(elig[key])))[:CALLS_PER_SETTING]]
    extract(picked)


def extract(picked):
    os.makedirs(OUT, exist_ok=True)
    index = []
    for (engine, task), r in picked:
        name = f"{engine.lower()}_{task}_run{r['run']}_call{r['call']}"
        src_dir = os.path.join(SRC, name)
        meta = json.load(open(os.path.join(src_dir, "meta.json")))
        if not os.path.exists(os.path.join(src_dir, "script.py")):
            print(f"{name}: NOT captured (program not rebuilt: {'; '.join(meta['notes'])})")
            continue
        trial = os.path.join(RM, meta["trial"])
        pkg = "duckloop" if engine == "DuckDB" else "pgloop"
        render = os.path.join(trial, pkg, "_render.py")
        with tempfile.TemporaryDirectory() as tmp:
            fake = os.path.join(tmp, "fake")
            for mod in ("duckdb", "psycopg", "psycopg2"):
                os.makedirs(os.path.join(fake, mod))
                open(os.path.join(fake, mod, "__init__.py"), "w").write(CAPTURE)
            box = os.path.join(tmp, "box")
            shutil.copytree(os.path.join(src_dir, "files"), box) if os.path.isdir(os.path.join(src_dir, "files")) \
                else os.makedirs(box)
            for fn, content in EXTRA_FILES.get(name, {}).items():
                open(os.path.join(box, fn), "w").write(content)
            prog = os.path.join(box, "__mock_prog__.py")
            shutil.copy(os.path.join(src_dir, "script.py"), prog)
            out = os.path.join(tmp, "out.jsonl")
            open(out, "w").close()
            env = dict(os.environ, PYTHONPATH=fake, MOCK_RENDER=render, MOCK_OUT=out, MOCK_PROG=prog,
                       PGDATABASE="warehouse")
            cp = subprocess.run([sys.executable, prog, *argv_of(meta)], cwd=box, env=env, capture_output=True, text=True, timeout=120)
            recs = [json.loads(l) for l in open(out) if l.strip()]
        if not recs or "parts" not in recs[-1]:
            print(f"{name}: NOT captured ({(cp.stderr.strip().splitlines() or [''])[-1][:150]})")
            continue
        rec = recs[-1]
        n = len(rec["parts"])
        ok = n == meta["issued"]
        d = os.path.join(OUT, name)
        os.makedirs(d, exist_ok=True)
        q = {"name": name, "engine": engine, "task": task, "run": meta["run"], "call": meta["call"],
             "trial": meta["trial"], "pkg": pkg, "n_issued": meta["issued"], "n_rendered": n,
             "depends_on_results": rec["dep"], **{k: rec[k] for k in ("prefix", "template", "parts", "sql_params",
                                                                       "top_k", "top_p", "order_by", "distinct")}}
        json.dump(q, open(os.path.join(d, "queries.json"), "w"), indent=1)
        index.append({k: q[k] for k in ("name", "engine", "task", "run", "call", "trial", "pkg", "n_issued", "n_rendered")}
                     | {"has_prefix": bool(q["prefix"].strip()), "sql_params": bool(q["sql_params"])})
        print(f"{name:34} N={n:6} issued={meta['issued']:6} {'OK' if ok else 'MISMATCH'} "
              f"prefix={'yes' if q['prefix'].strip() else 'no'} params={list(q['sql_params'])}")
    json.dump(index, open(os.path.join(os.path.dirname(OUT), "calls.json"), "w"), indent=1)


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", default=SRC, help="folder of saved calls (default: the 3-per-setting draw)")
    ap.add_argument("--out", default=os.path.dirname(OUT), help="experiment folder (calls/ + calls.json)")
    a = ap.parse_args()
    SRC, OUT = a.src, os.path.join(a.out, "calls")
    main()
