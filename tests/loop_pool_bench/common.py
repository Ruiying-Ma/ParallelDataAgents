"""Shared config + helpers for the loop batches-vs-pool benchmark.

Both settings run the SAME captured workload (captured/prefix.sql + parts.jsonl,
produced by capture_queries.py from the #70 pipeline) under the SAME resources:
    memory_limit = MEMORY_LIMIT, threads = THREADS   (instance-wide for both)

Setting 1 (setting1_batched.py): the runtime's UNION-ALL path — materialize the
prefix as a TEMP table, run parts in fused chunks of BATCH_SIZE, sequentially.

Setting 2 (setting2_pool.py): materialize the prefix as a REGULAR table in a
:memory: instance, run every part via an 8-cursor ThreadPoolExecutor (dynamic
work-stealing across non-uniform per-query times).
"""
from __future__ import annotations
import importlib.util, json, sys, types
from pathlib import Path

# ── knobs (same under both settings) ─────────────────────────────────────────
MEMORY_LIMIT = "8GB"     # matches the #70 sweep scripts' connect(...)
THREADS      = 4         # matches the #70 sweep scripts' connect(...)
BATCH_SIZE   = 8         # UNION-ALL chunk size (setting 1) and worker count (setting 2)
TEMP_DIR     = ".duckdb_tmp"   # spill dir (same for both)

# db.duckdb in the CWD must be the SMALL sample (run_on_worker.sh sets this up).
SAMPLE_DB = "db.duckdb"

HERE = Path(__file__).resolve().parent
CAPTURED = HERE / "captured"

# Base (sample) tables that setting 2 must qualify with the attached alias `s.`
# when materializing the prefix in the :memory: instance (they live in the
# read-only attached sample, not in :memory:). The prefix/parts otherwise
# reference the in-memory `name`/`events` tables and `habitual_returner_labels`.
BASE_TABLES = [
    "store_sales", "store_returns", "catalog_sales", "catalog_returns",
    "web_sales", "web_returns", "habitual_returner_labels",
]

# ── load the wrap runtime modules (reuse exact rendering / materialize / exec) ─
# The wrap package is assembled at trial setup as base duckloop/ + wrap overrides:
#   _render/_util/_log      -> base duckloop/ only
#   _sample/_plan_cost/...   -> overridden by the wrap variant
_WRAP = Path.home() / "ParallelAgents" / "duckloop_variants" / "loop_sample_db" / "wrap"
_BASE = Path.home() / "ParallelAgents" / "duckloop"

def load_wrap():
    """Load the wrap runtime submodules under a fake `wrap` package (avoids the
    package __init__ chain), preferring the wrap variant file and falling back to
    base duckloop/. Returns a dict of the modules we need."""
    if "wrap" not in sys.modules:
        pkg = types.ModuleType("wrap")
        pkg.__path__ = [str(_WRAP), str(_BASE)]   # relative imports search both
        sys.modules["wrap"] = pkg
    mods = {}
    # dependency-ish order: leaves first, then _sample (imports _chunker/_materialize/_plan_cost)
    for name in ["_util", "_log", "_render", "_chunker", "_materialize", "_plan_cost", "_loop", "_sample"]:
        f = _WRAP / f"{name}.py"
        if not f.exists():
            f = _BASE / f"{name}.py"
        if not f.exists():
            continue
        spec = importlib.util.spec_from_file_location(f"wrap.{name}", str(f))
        m = importlib.util.module_from_spec(spec); sys.modules[f"wrap.{name}"] = m
        try:
            spec.loader.exec_module(m); mods[name] = m
        except Exception as e:
            print(f"[common] note: could not load wrap.{name} from {f}: {e!r}")
    return mods

# ── captured workload I/O ────────────────────────────────────────────────────
def dump_captured(prefix_sql: str, parts: list[str], template: str, sql_params) -> None:
    CAPTURED.mkdir(parents=True, exist_ok=True)
    (CAPTURED / "prefix.sql").write_text(prefix_sql)
    (CAPTURED / "template.sql").write_text(template)
    with open(CAPTURED / "parts.jsonl", "w") as fh:
        for i, p in enumerate(parts):
            fh.write(json.dumps({"idx": i, "sql": p}) + "\n")
    (CAPTURED / "meta.json").write_text(json.dumps(
        {"n_parts": len(parts), "sql_params": sql_params, "batch_size": BATCH_SIZE}, indent=2))
    print(f"[capture] dumped {len(parts)} parts + prefix ({len(prefix_sql)} chars) to {CAPTURED}")

def load_captured():
    prefix = (CAPTURED / "prefix.sql").read_text()
    parts = [json.loads(l)["sql"] for l in open(CAPTURED / "parts.jsonl") if l.strip()]
    meta = json.loads((CAPTURED / "meta.json").read_text())
    return prefix, parts, meta

# ── prefix helpers ───────────────────────────────────────────────────────────
def cte_terminal_name(prefix_sql: str) -> str:
    """Terminal CTE name of a `WITH a AS (...), ..., name AS (...)` prefix — the
    table the parts reference. The #70 prefix's terminal CTE is `name`."""
    import re
    names = re.findall(r"(\w+)\s+AS\s*\(", prefix_sql)
    return names[-1] if names else "name"

def qualify_base_tables(sql: str, alias: str = "s") -> str:
    """Prefix bare occurrences of BASE_TABLES with `alias.` (word-boundary,
    skip if already qualified). Used by setting 2 to read the attached sample."""
    import re
    out = sql
    for t in BASE_TABLES:
        out = re.sub(rf"(?<![\w.])({t})\b", rf"{alias}.\1", out)
    return out
