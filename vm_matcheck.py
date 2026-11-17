#!/usr/bin/env python3
"""Validate the new materialization/write term on the real step-#99 `joined` body."""
import sys, time, re
from pathlib import Path
REPO = Path.home() / "ParallelAgents"
sys.path.insert(0, str(REPO / "tasks"))
sys.path.insert(0, str(REPO / "duckloop_variants" / "loop_sample_db" / "wrap"))
import duckdb, _plan_cost as pc, _sample_db_common as common

BASE = str(REPO / "tpcds" / "databases" / "base_sf100.duckdb")
SAMPLE = str(REPO / "tasks" / "fd_hard" / "trials"
             / "fd_hard_vanilla_cmpr_budg_duckloop_wrap_sf100_gpt-5.5_260719_070952"
             / "db.sample.duckdb")

# clean the extracted joined body: strip diff '+', WITH wrapper, and ss_visit_segment
raw = Path("/home/ruiying021120/joined_body.txt").read_text().splitlines()
lines = []
for ln in raw:
    ln = re.sub(r'^\+', '', ln)          # drop leading diff '+'
    if 'ss_visit_segment' in ln:          # task-injected col, absent from base_sf100
        continue
    lines.append(ln)
body = "\n".join(lines).strip()
body = body[body.index("SELECT"):]        # drop 'WITH joined AS ('
body = body.rsplit(")", 1)[0].strip()     # drop trailing ')'
CTE_BODY = body

import json
old = json.loads(Path(SAMPLE + ".sizes.json").read_text())
sc = duckdb.connect(SAMPLE); sc.execute("PRAGMA memory_limit='8GB'"); sc.execute("PRAGMA threads=4")
fc = duckdb.connect(BASE, read_only=True); fc.execute("PRAGMA memory_limit='8GB'"); fc.execute("PRAGMA threads=4")
budget = pc.effective_budget(sc)

TABLES = [t for t in old["sample"].keys()]
ndv, width = {}, {}
for t in TABLES:
    try:
        cols = [r[0] for r in sc.execute("SELECT column_name FROM information_schema.columns WHERE table_schema='main' AND table_name=? ORDER BY ordinal_position",[t]).fetchall()]
        if not cols: continue
        proj = ", ".join(f'approx_count_distinct("{c}")' for c in cols)
        row = sc.execute(f'SELECT {proj} FROM main."{t}"').fetchone()
        ndv[t] = {c:int(v or 0) for c,v in zip(cols,row)}
        types = {r[0]:r[1] for r in sc.execute("SELECT column_name,data_type FROM information_schema.columns WHERE table_schema='main' AND table_name=?",[t]).fetchall()}
        width[t] = {c: common._type_width_bytes(sc,t,c,types.get(c)) for c in cols}
    except Exception as e:
        pass
ndv_s = ndv_f = pc._flatten(ndv); w = pc._flatten(width)

# measure sample materialization time
t0 = time.perf_counter()
sc.execute(f"CREATE OR REPLACE TEMP TABLE joined AS {CTE_BODY}")
mat_dur = time.perf_counter() - t0

tree_s = pc.explain_tree(sc, CTE_BODY); tree_f = pc.explain_tree(fc, CTE_BODY)
es_mat = pc.plan_cost(tree_s, [], ndv_s, w, None, 0, budget)
ef_mat = pc.plan_cost(tree_f, [], ndv_f, w, None, 0, budget)
compute_ratio = ef_mat / es_mat
es_out = pc._root_card(tree_s); ef_out = pc._root_card(tree_f)
actual = sc.execute('SELECT count(*) FROM joined').fetchone()[0]
print(f"DuckDB est es_out={es_out:,}  ACTUAL materialized sample rows={actual:,}")
es_out = actual  # use exact materialized size, not the inflated multi-join estimate
row_width = pc._projected_row_width(sc, CTE_BODY, w)
pen_f = pc._MAT_DISK_PENALTY if ef_out*row_width > budget else 1.0
pen_s = pc._MAT_DISK_PENALTY if es_out*row_width > budget else 1.0
write_ratio = (ef_out/es_out) * (pen_f/pen_s)
ratio = max(compute_ratio, write_ratio)

print(f"body: {len(CTE_BODY)} chars, ~{CTE_BODY.count(',')+1} projected cols, "
      f"{CTE_BODY.upper().count('JOIN')} joins")
print(f"budget            = {budget/1024**3:.2f} GiB")
print(f"sample mat_dur    = {mat_dur*1000:.1f} ms")
print(f"es_out (sample)   = {es_out:,}")
print(f"ef_out (full)     = {ef_out:,}")
print(f"row_width         = {row_width} bytes  -> full out = {ef_out*row_width/1024**3:.1f} GiB, sample = {es_out*row_width/1024**2:.1f} MiB")
print(f"spill: full={'YES' if pen_f>1 else 'no'}  sample={'YES' if pen_s>1 else 'no'}   (penalty {pc._MAT_DISK_PENALTY}x)")
print(f"compute_ratio     = {compute_ratio:,.1f}")
print(f"write_ratio       = {write_ratio:,.1f}   (= {ef_out/es_out:,.1f} x {pen_f/pen_s:.0f})")
print("-"*60)
old_est = mat_dur * compute_ratio
new_est = mat_dur * ratio
print(f"OLD est_mat (compute only) = {old_est:.1f}s = {old_est/60:.2f} min")
print(f"NEW est_mat (max w/ write) = {new_est:.1f}s = {new_est/60:.2f} min = {new_est/3600:.2f} hr")
