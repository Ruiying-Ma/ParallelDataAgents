"""End-to-end exercise of wrap_pool's run_passes on the sf100 small sample:
materialize regular `name` on a rw conn, pool the first 8 (2 s timeout), pause,
pool the rest, print the discard sentinel, return. original_path=None => small
pass only (no escalation). Feeds 'Y' on stdin for the first-batch pause.
"""
import importlib.util, sys, types, re, json
from pathlib import Path
import duckdb

ROOT = Path.home() / "ParallelAgents"
WP = ROOT / "duckloop_variants/loop_sample_db/wrap_pool"
WRAP = ROOT / "duckloop_variants/loop_sample_db/wrap"
BASE = ROOT / "duckloop"
pkg = types.ModuleType("wpx"); pkg.__path__ = [str(WP), str(WRAP), str(BASE)]
sys.modules["wpx"] = pkg
mods = {}
for name in ["_util", "_log", "_render", "_chunker", "_materialize", "_plan_cost", "_loop", "_sample"]:
    f = next((d / f"{name}.py" for d in (WP, WRAP, BASE) if (d / f"{name}.py").exists()), None)
    spec = importlib.util.spec_from_file_location(f"wpx.{name}", str(f))
    m = importlib.util.module_from_spec(spec); sys.modules[f"wpx.{name}"] = m
    spec.loader.exec_module(m); mods[name] = m
S, CH = mods["_sample"], mods["_chunker"]

HERE = Path(__file__).resolve().parent
prefix = (HERE / "captured/prefix.sql").read_text()
parts = [json.loads(l)["sql"] for l in open(HERE / "captured/parts.jsonl") if l.strip()]
chunks = CH.make_chunks(parts)

# synthesize param schema + combos from the parts (real loop wouldn't need this;
# _render_parts supplies them). Enough to exercise the sentinel.
def combo(p):
    pid = re.search(r"p\.prefix_id = '([^']*)'", p)
    act = re.search(r"e3\.activity = '([^']*)'", p)
    jk = re.search(r"ON\s+p\.(\w+)\s*=", p)
    return (pid.group(1) if pid else None, act.group(1) if act else None,
            jk.group(1) if jk else None)
keys = ["prefix_id", "activity", "join_key"]
combos = [combo(p) for p in parts]

conn = duckdb.connect("db.duckdb", config={
    "threads": 4, "memory_limit": "8GB",
    "temp_directory": ".dtmp", "max_temp_directory_size": "20GB"})

import time as _t
_t0 = _t.perf_counter()
df = S.run_passes(conn, prefix, chunks, [], param_keys=keys, param_combos=combos,
                  original_path=None, threads=4, memory_limit="8GB")
_tot = _t.perf_counter() - _t0
print(f"\n[e2e] TOTAL run_passes wall time = {_tot:.1f}s")
print("[e2e] run_passes returned:", None if df is None else f"{df.shape} rows x cols")
n = conn.execute('SELECT count(*) FROM "name"').fetchone()[0]
print(f"[e2e] regular `name` persisted in sample: {n:,} rows")
conn.close()
