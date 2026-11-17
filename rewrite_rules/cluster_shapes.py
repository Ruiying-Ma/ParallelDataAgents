"""Cluster con.loop candidates by their unoptimized-logical-plan shape, and emit a plan
TEMPLATE per cluster (the shape with placeholders located in it).

Pipeline
--------
1. instantiate every candidate (duckloop's product + where + distinct),
2. render + BIND each to its unoptimized logical plan (waddle's read_unopt_plan -- NOT EXPLAIN,
   which is alias-blind: it shows a projection item's alias, hiding a placeholder behind it),
3. cluster by plan STRUCTURE (operator names + nesting; extra_info ignored),
4. per cluster, ANTI-UNIFY all members -> a template tree: each operator's extra_info key is
   either a fixed value (agreed by every member) or a placeholder (differs), labelled with the
   hole(s) that explain the difference.

Why bind ALL candidates (not a covering subset): a placeholder is "a payload that varies across
the WHOLE cluster." A subset can show a payload as fixed while the full cluster varies it -> a
missed placeholder. So clustering + template recovery both run over every member.

Why the unoptimized logical plan (not the AST, not the optimized plan):
  * it is a relational-operator tree (Scan/Join/Filter/Aggregate/Project) -- the granularity a
    prefix is materialized at -- with scalar expressions collapsed into per-operator payload,
  * disabling the optimizer keeps it cardinality-STABLE across instantiations, and keeps filters
    as their own FILTER nodes (LogicalGet.table_filters stays empty), so pull-up stays structural.

Robustness: the node schema is uniformly {name, extra_info:{...}, children:[...]}. The extra_info
KEYS are operator- and version-specific display strings, so we never name a key: cluster on
name+children, and compare extra_info values opaquely, key by key.

CLI:  python cluster_shapes.py <path/to/loop_script.py>
"""

import os
import re
import json
import itertools
import collections
import importlib.util
import pathlib
import argparse
import duckdb


# ---------------------------------------------------------------------------
# instantiation (reproduces duckloop's multi-placeholder semantics)
# ---------------------------------------------------------------------------
def assignments_from_lists(kw, where=None, distinct=False):
    """Yield placeholder assignments = Cartesian product of the placeholder lists,
    with duckloop's optional ``where`` filter and ``distinct`` (unordered) dedup."""
    names = list(kw)
    seen = set()
    for combo in itertools.product(*(kw[n] for n in names)):
        a = dict(zip(names, combo))
        if where is not None and not where(**a):
            continue
        if distinct:
            k = frozenset(combo)
            if k in seen:
                continue
            seen.add(k)
        yield a


def render(template, assignment):
    s = template
    for k, v in assignment.items():
        s = s.replace("{" + k + "}", str(v))
    return s


# ---------------------------------------------------------------------------
# unoptimized logical plan -- via the `waddle` extension's read_unopt_plan(sql)
# ---------------------------------------------------------------------------
# We DON'T use EXPLAIN: it renders aliased projection/aggregate items via Expression::GetName()
# -> the ALIAS ("SELECT (a+b) AS x" shows "x"), so a placeholder hidden behind an alias looks
# invariant across candidates (the 26.py bug). read_unopt_plan emits Expression::ToString() -- the
# FULL expression -- in each node's `expressions` list, with the alias kept in params. We normalise
# its {name, expressions, params, children} nodes into the same {name, extra_info, children} schema
# the rest of the pipeline consumes, overriding extra_info["Expressions"] with the truthful list.
WADDLE_EXT = os.environ.get(
    "WADDLE_EXT",
    os.path.expanduser("~/ParallelAgents/read_unopt_ext/build/release/extension/waddle/"
                       "waddle.duckdb_extension"))


def _load_waddle(con):
    con.execute(f"LOAD '{WADDLE_EXT}'")
    return con


# read_unopt_plan's role -> the extra_info key it overrides (ParamsToString's display key).
_ROLE_KEY = {"expressions": "Expressions", "groups": "Groups", "conditions": "Conditions",
             "orders": "Orders", "distinct": "Distinct"}


def _normalize(node):
    """read_unopt_plan node {name, exprs:{role:[{t,c}]}, params, children}
    -> {name, extra_info, columns, children}.

    extra_info starts as params (ParamsToString display) and each role's TRUTHFUL ToString list
    OVERRIDES its alias-blind display key (Expressions/Groups/Conditions/Orders/Distinct) -- so
    a placeholder is visible no matter which operator field it hides in, not just projections.
    `columns` (per projection/filter item, from DuckDB's bound tree) is a SIBLING field the pull-up
    reads; clustering/anti-unify only look at extra_info + children."""
    ex = node.get("exprs") or {}
    extra = dict(node.get("params") or {})
    binds = {}                                            # per extra_info key: per-item [bindings]
    for role, key in _ROLE_KEY.items():
        lst = ex.get(role)
        if lst:
            extra[key] = [e["t"] for e in lst]           # display text (alias-derived; may mask)
            binds[key] = [list(e.get("b") or []) for e in lst]   # TRUE identity (ColumnBinding)
    if node.get("scan") is not None:                     # LogicalGet projected columns (leaf identity)
        extra["ScanColumns"] = node["scan"]
    cols = [e.get("c") or [] for e in ex.get("expressions", [])]
    return {"name": node["name"], "extra_info": extra, "columns": cols, "binds": binds,
            "children": [_normalize(c) for c in node.get("children", [])]}


# CTE inlining is ON by default (flattens CTE walls so invariant work fuses into one prefix).
# Set cluster_shapes.INLINE_CTES = False to keep CTE nodes (e.g. for comparison / debugging).
INLINE_CTES = True


def _read_plan(cur, sql):
    js = cur.execute("SELECT plan FROM read_unopt_plan(?, inline_ctes := ?)",
                     [sql, INLINE_CTES]).fetchone()[0]
    return _normalize(json.loads(js))


def logical_plan(con, sql):
    """Root node of the unoptimized logical plan, with truthful expressions (waddle)."""
    return _read_plan(con, sql)


def plan_struct(node):
    """Clustering key: operator names + nesting ONLY. extra_info (operator/version-specific,
    and where placeholders live) is deliberately excluded and recovered by anti-unification."""
    return (node["name"], tuple(plan_struct(c) for c in node.get("children", [])))


def open_catalog(db_path):
    """Open the REAL database read-only (waddle loaded), to bind against. Binding is schema-only
    (the unoptimized logical plan is cardinality-independent), so a small same-schema sample binds
    identically to the full sf100 DB. This is what the worker tests use."""
    return _load_waddle(duckdb.connect(
        db_path, read_only=True, config={"allow_unsigned_extensions": "true"}))


def catalog_ddl(queries):
    """DDL for a schema-only catalog derived from the queries (fallback when there's no real DB).
    Returned as a list of CREATE TABLE strings so worker processes can rebuild it independently."""
    tbl_cols = collections.defaultdict(set)
    ctes = set()
    for q in queries:
        ctes |= {m.lower() for m in re.findall(r"\b([A-Za-z_]\w*)\s+AS\s*\(", q, re.I)}
        alias2tbl = {}
        for t, a in re.findall(
            r"\b(?:FROM|JOIN)\s+([A-Za-z_]\w*)(?:\s+(?:AS\s+)?([A-Za-z_]\w*))?", q, re.I
        ):
            a = a if a and a.upper() not in ("ON", "WHERE", "GROUP", "JOIN", "INNER",
                                             "LEFT", "RIGHT", "FULL", "CROSS", "UNION") else t
            alias2tbl[a] = t
            tbl_cols[t]
        for a, c in re.findall(r"\b([A-Za-z_]\w*)\.([A-Za-z_]\w*)", q):
            if a in alias2tbl:
                tbl_cols[alias2tbl[a]].add(c)
        if len(alias2tbl) == 1:                       # unqualified cols -> lone table
            t = next(iter(alias2tbl.values()))
            for c in re.findall(r"\b([a-z]{2,5}_[A-Za-z_]\w*)\b", q):
                tbl_cols[t].add(c)
    ddl = []
    for t, cols in tbl_cols.items():
        if t.lower() in ctes or not cols:             # CTEs are not base tables
            continue
        ddl.append(f'CREATE TABLE "{t}" (' + ", ".join(f'"{c}" DOUBLE' for c in cols) + ")")
    return ddl


def build_catalog_from_queries(queries):
    """FALLBACK catalog for local dev with no DB (an in-memory con from catalog_ddl)."""
    con = duckdb.connect()
    for stmt in catalog_ddl(queries):
        try:
            con.execute(stmt)
        except duckdb.Error:
            pass
    return con


# ---------------------------------------------------------------------------
# bind + plan, parallel over all cores (the only expensive step)
# ---------------------------------------------------------------------------
# THREADS, not processes: DuckDB releases the GIL during query execution, so EXPLAINs on separate
# cursors of ONE connection run concurrently. The catalog is opened ONCE (not per worker) and the
# plan dicts stay in-process (no pickling / IPC) -- both a big win over a process pool, especially
# for a large DB file or a large sweep.
_PARALLEL_MIN = 128        # below this, threads aren't worth the setup


def _make_con(db_path, ddl):
    if db_path:
        return open_catalog(db_path)                  # real DB, read-only
    con = _load_waddle(duckdb.connect(config={"allow_unsigned_extensions": "true"}))
    for stmt in ddl or ():
        try:
            con.execute(stmt)
        except duckdb.Error:
            pass
    return con


def _prep(cur):
    return cur                                        # waddle is loaded on the connection; no pragmas


def _explain(cur, sql):
    try:
        return _read_plan(cur, sql)
    except duckdb.Error as e:
        return {"__error__": str(e)[:80]}


def _safe_plan(con, sql):                             # used by the caller-supplied-con path
    return _explain(_prep(con), sql)


def bind_all(queries, db_path=None, ddl=None, processes=None):
    """Return the unoptimized logical plan for each query, parallel across all cores.

    Opens ONE read-only catalog and fans the EXPLAINs across a thread pool -- each thread uses its
    own con.cursor() (with a one-time pragma setup); DuckDB runs them concurrently. No per-worker
    catalog re-open, no IPC."""
    n = len(queries)
    if processes is None:
        processes = os.cpu_count() or 1
    con = _make_con(db_path, ddl)                     # opened ONCE
    if processes <= 1 or n < _PARALLEL_MIN:
        cur = _prep(con.cursor())
        return [_explain(cur, q) for q in queries]

    import threading
    from concurrent.futures import ThreadPoolExecutor
    local = threading.local()

    def work(sql):
        cur = getattr(local, "cur", None)
        if cur is None:
            cur = local.cur = _prep(con.cursor())     # one cursor per thread
        return _explain(cur, sql)

    with ThreadPoolExecutor(max_workers=processes) as ex:
        return list(ex.map(work, queries))


# ---------------------------------------------------------------------------
# anti-unification: aligned plans of one cluster -> a template tree
# ---------------------------------------------------------------------------
def _payload_display(node, key):
    """String form of one extra_info value for DISPLAY (lists -> stable string), '' if absent."""
    v = (node.get("extra_info") or {}).get(key)
    return "" if v is None else (v if isinstance(v, str) else json.dumps(v))


def _payload_value(node, key):
    """Comparison key = display value PLUS the per-item column BINDINGS. The alias-derived text can
    hide which column a ref reads (`a AS k` and `state AS k` both print 'k'); the ColumnBinding
    can't, so folding it in makes hole detection see the difference. Display uses _payload_display."""
    base = _payload_display(node, key)
    b = (node.get("binds") or {}).get(key)
    return base if not b else base + "\x00" + json.dumps(b)


def anti_unify_strings(values):
    """Fixed text + a {…} hole where members differ. Coarse: collapses all differing regions
    into one common-prefix / common-suffix hole (fine for display + single-region payloads)."""
    if len(set(values)) == 1:
        return values[0]
    pre = os.path.commonprefix(values)
    suf = os.path.commonprefix([v[::-1] for v in values])[::-1]
    m = min(len(v) for v in values)
    if len(pre) + len(suf) > m:                       # avoid prefix/suffix overlap
        suf = suf[len(pre) + len(suf) - m:]
    return f"{pre}{{…}}{suf}"


def explaining_holes(values, assigns, holes):
    """Hole(s) whose value explains this payload's variation. A hole h qualifies iff, with ALL
    other holes fixed, the payload still varies (so h is the cause). Correct for payloads fed by
    several holes (each independent cause is attributed). Requires the full member set."""
    out = []
    for h in holes:
        groups = collections.defaultdict(set)
        for v, a in zip(values, assigns):
            groups[tuple(a[k] for k in holes if k != h)].add(v)
        if any(len(s) > 1 for s in groups.values()):
            out.append(h)
    return out


def anti_unify(plans, assigns, holes):
    """plans: logical-plan roots with identical plan_struct; assigns: their assignments.
    Returns a template tree: {op, payload:{key: {fixed}|{template,holes}}, children}."""
    def merge(aligned, idxs):
        keys = set().union(*[(n.get("extra_info") or {}).keys() for n in aligned])
        payload = {}
        for k in sorted(keys):
            vals = [_payload_value(n, k) for n in aligned]      # binding-augmented -> for the decision
            disp = [_payload_display(n, k) for n in aligned]    # clean text        -> for the template
            if len(set(vals)) == 1:
                payload[k] = {"fixed": disp[0]}
            else:
                payload[k] = {"template": anti_unify_strings(disp),
                              "holes": explaining_holes(vals, [assigns[i] for i in idxs], holes)}
        kid_groups = list(zip(*[n.get("children", []) for n in aligned]))   # struct equal -> aligns
        return {"op": aligned[0]["name"], "payload": payload,
                "children": [merge(list(g), idxs) for g in kid_groups]}
    return merge(plans, list(range(len(plans))))


# ---------------------------------------------------------------------------
# top-level analysis
# ---------------------------------------------------------------------------
def analyze(template, kw, where=None, distinct=False, con=None, db_path=None, processes=None):
    """Bind EVERY candidate (parallel), cluster by plan structure, and anti-unify each cluster
    over all its members. Binds against the REAL database at ``db_path`` (read-only) when given;
    falls back to a query-derived schema only for local dev with no DB. Pass a prebuilt ``con``
    to force serial binding against it. Returns
    {'n', 'n_clusters', 'clusters': [{count, template}, ...], 'catalog', 'timing'}."""
    import time
    holes = sorted(kw)
    assigns = list(assignments_from_lists(kw, where=where, distinct=distinct))
    queries = [render(template, a) for a in assigns]
    catalog = "real" if (con is not None or db_path) else "derived"

    t = time.perf_counter()
    if con is not None:                                       # caller-supplied catalog -> serial
        plans = [_safe_plan(con, q) for q in queries]
    else:
        ddl = None if db_path else catalog_ddl(queries)
        plans = bind_all(queries, db_path=db_path, ddl=ddl, processes=processes)
    t_bind = time.perf_counter() - t

    clusters = collections.defaultdict(lambda: {"plans": [], "assigns": []})
    errors = collections.Counter()
    t = time.perf_counter()
    for a, lp in zip(assigns, plans):
        if isinstance(lp, dict) and "__error__" in lp:
            errors[lp["__error__"]] += 1
            continue
        c = clusters[plan_struct(lp)]
        c["plans"].append(lp)
        c["assigns"].append(a)
    out = [{"count": len(c["plans"]),
            "template": anti_unify(c["plans"], c["assigns"], holes),
            "plans": c["plans"], "assigns": c["assigns"]}   # exposed for the pull-up (Option A)
           for c in clusters.values()]
    t_anti = time.perf_counter() - t
    out.sort(key=lambda cl: -cl["count"])
    return {"n": len(assigns), "n_clusters": len(out), "clusters": out,
            "bind_errors": dict(errors), "catalog": catalog,
            "timing": {"bind_plan_ms": t_bind * 1e3, "cluster_anti_unify_ms": t_anti * 1e3}}


def capture_loop(path):
    """Import a loop script, stub con.loop, and capture (template, placeholder-lists,
    where, distinct)."""
    cap = {}

    class _Stub:
        def loop(self, template, *a, **k):
            cap["template"] = template
            cap["kw"] = {n: v for n, v in k.items()
                         if isinstance(v, (list, tuple)) and v and isinstance(v[0], str)}
            cap["where"] = k.get("where")
            cap["distinct"] = bool(k.get("distinct", False))
            raise SystemExit

    real = duckdb.connect

    def _fake_connect(*a, **k):
        if a and isinstance(a[0], str):     # the db path the script opens
            cap.setdefault("db_path", a[0])
        return _Stub()

    duckdb.connect = _fake_connect
    try:
        spec = importlib.util.spec_from_file_location("loop_script", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    except SystemExit:
        pass
    finally:
        duckdb.connect = real
    return cap


def _print_template(t, depth=0):
    lines = ["  " * depth + t["op"]]
    for k in sorted(t["payload"]):
        p = t["payload"][k]
        if "fixed" in p:
            v = p["fixed"]
            if v and v != "None":
                lines.append("  " * depth + f"    {k} = {v}")
        else:
            hs = ",".join(p["holes"]) or "?"
            lines.append("  " * depth + f"    {k} = {{{hs}}}  {p['template']}")
    for c in t["children"]:
        lines += _print_template(c, depth + 1)
    return lines


def _report(path, db=None, jobs=None):
    import time
    cap = capture_loop(path)
    # real DB: explicit --db, else the path the script opens (if it exists next to it / cwd)
    db_path = db
    if db_path is None and cap.get("db_path"):
        cand = cap["db_path"]
        for base in ("", str(pathlib.Path(path).parent)):
            if os.path.exists(os.path.join(base, cand) if base else cand):
                db_path = os.path.join(base, cand) if base else cand
                break
    t0 = time.perf_counter()
    r = analyze(cap["template"], cap["kw"], where=cap.get("where"),
                distinct=cap.get("distinct", False), db_path=db_path, processes=jobs)
    dt = time.perf_counter() - t0
    tm = r["timing"]
    print(f"\n=== {pathlib.Path(path).name} ===")
    print(f"candidates: {r['n']}  |  {r['n_clusters']} clusters  |  catalog={r['catalog']}"
          + (f" ({db_path})" if r['catalog'] == 'real' else "")
          + f"  |  bind+plan {tm['bind_plan_ms']:.0f} ms, cluster+anti {tm['cluster_anti_unify_ms']:.0f} ms"
          + f"  ({dt*1000:.0f} ms total, {jobs or os.cpu_count()} jobs)")
    if r["bind_errors"]:
        print("  bind errors:", r["bind_errors"])
    for i, cl in enumerate(r["clusters"]):
        print(f"\n--- cluster {i}  (x{cl['count']}) ---")
        for line in _print_template(cl["template"]):
            print("  " + line)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("script", help="path to a con.loop(...) script")
    ap.add_argument("--db", help="real database file to bind against (full sf100 or a same-schema "
                                 "sample); defaults to the DB the script opens, else a derived one")
    ap.add_argument("--jobs", type=int, default=None,
                    help="parallel worker processes for binding (default: all cores)")
    args = ap.parse_args()
    _report(args.script, db=args.db, jobs=args.jobs)
