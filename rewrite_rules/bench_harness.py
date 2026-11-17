"""Benchmark harness: baseline (duckloop pool, NO prefix) vs ast_rewrite (in-mem prefix).

SEPARATE code — does NOT modify wrap_pool / wrap_pool_pertable. Both methods execute the SAME
per-candidate queries through duckloop's OWN 8-cursor pool (`_sample._run_pool`), so the only
difference measured is the ast_rewrite prefix hoist. The per-query discard timeout is disabled
(all queries run on both, matching the 'no top_k' setup).

Method (1) baseline:  open the sample, pool-run the ORIGINAL rendered queries (no prefix).
Method (2) ast_rewrite: open the base sample READ-ONLY, ATTACH ':memory:' scratch (READ_WRITE),
  materialize every ast_rewrite prefix into scratch (FULL — no sub-sampling), then pool-run the
  REWRITTEN queries (prefix refs qualified `scratch."<name>"`; bare base tables resolve in the
  read-only base). Follows INMEM_PREFIX_PLAN config-(a).

Correctness: the two pooled runs are compared per query (`__dl_qidx__`) as float-tolerant multisets.
"""
import os, re, sys, time, importlib.util
import duckdb

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
import ast_rewrite as ar


def _assemble_wrap_pool():
    """Assemble the `wrap_pool` variant package (base always-files + wrap + wrap_pool overlay) into a
    temp dir and import it, exactly as tasks/runner.py does. We only need its `_run_pool` executor +
    `_chunker`; the pertable variant only overrides run_passes (which we bypass), so wrap_pool's pool
    suffices for both tool families and its full (un-subsampled) prefix is what we want."""
    import shutil, importlib
    root = os.path.join(_HERE, "..", "duckloop_variants", "loop_sample_db")
    base = os.path.join(_HERE, "..", "duckloop")            # base skeleton (_util/_log)
    dst = os.path.join(os.environ.get("TMPDIR", "/tmp"), "dl_bench_wrap_pool")
    pkg = os.path.join(dst, "dlpool")
    os.makedirs(pkg, exist_ok=True)
    open(os.path.join(pkg, "__init__.py"), "w").write("")   # plain package; skip wrap __init__ side effects
    copies = ([(base, f) for f in ("_util.py", "_log.py")]
              + [(f"{root}/wrap", f) for f in ("_chunker.py", "_loop.py", "_materialize.py",
                                               "_plan_cost.py", "_render.py", "_sample.py")]
              + [(f"{root}/wrap_pool", f) for f in ("_sample.py", "_loop.py", "_render.py", "_stddev.py")])
    for srcdir, f in copies:
        src = os.path.join(srcdir, f)
        if os.path.exists(src):
            shutil.copy(src, os.path.join(pkg, f))
    sys.path.insert(0, dst)
    _s = importlib.import_module("dlpool._sample")
    _c = importlib.import_module("dlpool._chunker")
    return _s, _c


_sample, _chunker = _assemble_wrap_pool()

_sample._per_query_timeout = lambda *a, **k: 1e6   # ~11 days: no discards, no time_t overflow
_QIDX = _sample._QIDX
CONTROL = {"where", "distinct", "top_k", "top_p", "order_by"}


# ---------------------------------------------------------------------------
# capture con.loop from a script (run it from its own dir; grab all sweep kwargs)
# ---------------------------------------------------------------------------
def capture(path):
    cap = {}

    class _Stub:
        def loop(self, template, *a, **k):
            cap["template"] = template
            cap["kw"] = {n: list(v) for n, v in k.items()
                         if isinstance(v, (list, tuple)) and v and n not in CONTROL}
            cap["where"] = k.get("where")
            cap["distinct"] = bool(k.get("distinct", False))
            raise SystemExit
    real = duckdb.connect
    duckdb.connect = lambda *a, **k: _Stub()
    d = os.path.dirname(os.path.abspath(path)); cwd = os.getcwd(); before = set(sys.modules)
    sys.path.insert(0, d); os.chdir(d)
    try:
        spec = importlib.util.spec_from_file_location("loop_script", os.path.basename(path))
        importlib.util.module_from_spec(spec).__class__  # noqa
        m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    except SystemExit:
        pass
    finally:
        duckdb.connect = real; os.chdir(cwd)
        try: sys.path.remove(d)
        except ValueError: pass
        for mm in set(sys.modules) - before: del sys.modules[mm]
    return cap


# ---------------------------------------------------------------------------
# rendering + ast_rewrite planning
# ---------------------------------------------------------------------------
def render_all(cap):
    asgs = list(ar.assignments(cap["kw"], where=cap.get("where"), distinct=cap.get("distinct", False)))
    originals = [ar.render(cap["template"], a) for a in asgs]
    return originals


def _qualify(sql, rename):
    """Rewrite bare/quoted prefix table refs `_pfxK` -> `scratch."<uname>"`."""
    for name, uname in rename.items():
        sql = sql.replace(f'"{name}"', f'scratch."{uname}"')
        sql = re.sub(rf'(?<![\w".]){re.escape(name)}(?![\w"])', f'scratch."{uname}"', sql)
    return sql


def ast_plan(originals, con):
    """Return (loop_parts[global], prefixes{uname:sql}, timing, ncuts). loop_parts are the rewritten
    per-candidate queries in GLOBAL order (aligned with `originals`); prefix names are globally unique
    and qualified to the scratch catalog in the loop queries."""
    t = {}
    t0 = time.perf_counter()
    members = [ar.parse(o)["node"] for o in originals]
    t["parse"] = time.perf_counter() - t0
    t1 = time.perf_counter()
    clusters = ar.cluster([{"node": m} for m in members])
    t["cluster"] = time.perf_counter() - t1
    loop_parts = [None] * len(originals)
    prefixes = {}
    ncuts = 0
    t_cuts = t_emit = 0.0
    for gi, (sig, idxs) in enumerate(clusters):
        a = time.perf_counter()
        tmpl = ar.annotate([members[i] for i in idxs])
        cuts = ar.find_cuts(tmpl, members, idxs, con)
        t_cuts += time.perf_counter() - a
        ncuts += len(cuts)
        b = time.perf_counter()
        pfx, loops = ar.emit(members, cuts, idxs, con=con)
        t_emit += time.perf_counter() - b
        rename = {}
        for name, sql in pfx.items():
            uname = f"dl_g{gi}_{name}"
            prefixes[uname] = sql
            rename[name] = uname
        for j, gidx in enumerate(idxs):
            loop_parts[gidx] = _qualify(loops[j], rename)
    t["annotate_find_cuts"] = t_cuts
    t["emit"] = t_emit
    t["ast_total"] = time.perf_counter() - t0
    return loop_parts, prefixes, t, ncuts


# ---------------------------------------------------------------------------
# pooled execution (duckloop's own pool; timeout disabled)
# ---------------------------------------------------------------------------
def pool_exec(conn, parts):
    chunks = _chunker.make_chunks(parts)
    indexed = _sample._index_chunks(chunks)
    combined, ran, elapsed, per_q, discarded = _sample._run_pool(
        conn, "", indexed, {}, total_queries=len(parts), logger=None, kind="bench")
    return combined, elapsed, discarded


def _config(conn, mem, threads):
    if mem is not None:
        conn.execute(f"PRAGMA memory_limit='{mem}'")
    if threads is not None:
        conn.execute(f"PRAGMA threads={int(threads)}")


# ---------------------------------------------------------------------------
# the two methods
# ---------------------------------------------------------------------------
def run_baseline(sample_path, originals, mem, threads):
    t = {}
    e0 = time.perf_counter()
    a = time.perf_counter()
    conn = duckdb.connect(sample_path, read_only=True)
    _config(conn, mem, threads)
    t["connect"] = time.perf_counter() - a
    a = time.perf_counter()
    combined, exec_s, disc = pool_exec(conn, originals)
    t["exec"] = time.perf_counter() - a
    t["e2e"] = time.perf_counter() - e0
    conn.close()
    return combined, t, disc


def run_rewrite(sample_path, originals, mem, threads):
    t = {"materialize_each": {}}
    e0 = time.perf_counter()
    a = time.perf_counter()
    conn = duckdb.connect(sample_path, read_only=True)          # config-(a): base READ-ONLY
    _config(conn, mem, threads)
    t["connect_base"] = time.perf_counter() - a
    a = time.perf_counter()
    conn.execute("ATTACH ':memory:' AS scratch (READ_WRITE)")   # scratch MUST be read-write
    t["attach_scratch"] = time.perf_counter() - a
    loop_parts, prefixes, t_ast, ncuts = ast_plan(originals, conn)
    t["ast"] = t_ast
    t["ncuts"] = ncuts
    a = time.perf_counter()
    prefix_rows = {}
    for uname, sql in prefixes.items():                          # FULL prefix — no sub-sampling
        m0 = time.perf_counter()
        conn.execute(f'CREATE TABLE scratch."{uname}" AS {sql}')
        prefix_rows[uname] = conn.execute(f'SELECT count(*) FROM scratch."{uname}"').fetchone()[0]
        t["materialize_each"][uname] = time.perf_counter() - m0
    t["materialize_total"] = time.perf_counter() - a
    t["prefix_rows"] = prefix_rows
    a = time.perf_counter()
    combined, exec_s, disc = pool_exec(conn, loop_parts)
    t["exec"] = time.perf_counter() - a
    t["e2e"] = time.perf_counter() - e0
    conn.close()
    return combined, t, disc, prefixes, loop_parts


# ---------------------------------------------------------------------------
# correctness: compare two pooled results per query id, float-tolerant
# ---------------------------------------------------------------------------
def _num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _cell_key(x, tol):
    """Stable, comparable key for one cell. NaN is normalized to a sentinel so that
    NaN == NaN (avg over an empty group is NaN in both runs and must NOT count as a diff)."""
    v = _num(x)
    if v is None:
        return ("s", str(x))
    if v != v:            # NaN: nan != nan would otherwise flag identical rows
        return ("nan",)
    return ("n", round(v, tol))


def _key_rows(df, tol=6):
    """{qidx -> Counter of row-keys} where numbers are rounded (float summation order differs)."""
    from collections import Counter, defaultdict
    out = defaultdict(Counter)
    if df is None:
        return out
    cols = [c for c in df.columns if c != _QIDX]
    for row in df.itertuples(index=False):
        d = dict(zip(df.columns, row))
        q = d[_QIDX]
        key = tuple(_cell_key(d[c], tol) for c in cols)
        out[int(q)][key] += 1
    return out


def compare(df1, df2):
    """Return (ok, n_queries, n_mismatch, sample_mismatch_qids)."""
    a, b = _key_rows(df1), _key_rows(df2)
    qids = set(a) | set(b)
    bad = [q for q in qids if a.get(q) != b.get(q)]
    return (len(bad) == 0, len(qids), len(bad), sorted(bad)[:5])


def signature(df):
    """Per-query hash of the (float-rounded) result rows, so two SEPARATE cold processes' outputs
    can be compared for correctness without shipping full result sets."""
    import hashlib
    out = {}
    for q, counter in _key_rows(df).items():
        items = sorted((repr(k), c) for k, c in counter.items())
        out[str(q)] = hashlib.md5(repr(items).encode()).hexdigest()
    return out
