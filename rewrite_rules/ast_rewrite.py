"""AST-based cluster_shapes + pullup.

Instead of the logical plan, we work on DuckDB's parse tree (json_serialize_sql):
  1. instantiate every candidate, parse each to an AST,
  2. CLUSTER by structural signature (skeleton with expression contents wildcarded),
  3. per cluster, ANTI-UNIFY members -> a template AST with holes at the finest divergence,
  4. PULL-UP on the AST (rules 1-7 as SQL rewrites; CTEs treated as inlined; prefix by wrapping),
  5. emit prefix SQL + loop template via json_deserialize_sql,
  6. verify each candidate against the original (equivalence oracle).

AST shape (json_serialize_sql): a statement is {node: SELECT_NODE|SET_OPERATION_NODE, ...}.
  SELECT_NODE: {cte_map:{map:[{key,value:{query:{node}}}]}, select_list:[expr], from_table:tref,
                where_clause:expr|null, group_expressions:[expr], having, qualify, modifiers, ...}
  expr: {class, type, alias, query_location, <typed slots>}  (COLUMN_REF.column_names,
        CONSTANT.value, COMPARISON.left/right, CONJUNCTION/OPERATOR/FUNCTION.children, CAST.child, ...)
  tref: BASE_TABLE{table_name}, JOIN{left,right,condition,join_type}, SUBQUERY{subquery:{node}}, ...
"""
import json
import itertools
import duckdb


# ---------------------------------------------------------------------------
# parse / deparse
# ---------------------------------------------------------------------------
_con = None


def _c():
    global _con
    if _con is None:
        _con = duckdb.connect()
        _con.execute("INSTALL json; LOAD json")
    return _con


def parse(sql):
    """SQL string -> statement AST dict (the single statement in `statements`)."""
    js = _c().execute("SELECT json_serialize_sql(?)", [sql]).fetchone()[0]
    d = json.loads(js)
    if d.get("error"):
        raise ValueError(d.get("error_message", "parse error"))
    return d["statements"][0]


def deparse(stmt):
    """statement AST dict -> SQL string."""
    wrapper = {"error": False, "statements": [stmt]}
    return _c().execute("SELECT json_deserialize_sql(?)", [json.dumps(wrapper)]).fetchone()[0]


# ---------------------------------------------------------------------------
# instantiation (reuse duckloop semantics)
# ---------------------------------------------------------------------------
def assignments(kw, where=None, distinct=False):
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


def render(template, a):
    s = template
    for k, v in a.items():
        s = s.replace("{" + k + "}", str(v))
    return s


# ---------------------------------------------------------------------------
# structural signature -> clusters
# ---------------------------------------------------------------------------
# A node is an EXPRESSION iff it has a "class" key; statement/table nodes have "type" only.
def is_expr(n):
    return isinstance(n, dict) and "class" in n


def _node(x):
    """Unwrap {node:...} / {query:{node:...}} wrappers to the underlying SELECT/SETOP node."""
    while isinstance(x, dict) and "node" not in x and "type" not in x:
        if "query" in x:
            x = x["query"]
        elif "subquery" in x:
            x = x["subquery"]
        else:
            break
    return x.get("node", x) if isinstance(x, dict) and "node" in x else x


def where_conjuncts(w):
    """Top-level AND conjuncts of a where/having clause (list of expr), [] if none."""
    if not w:
        return []
    if w.get("type") == "CONJUNCTION_AND":
        return list(w.get("children", []))
    return [w]


# Serialized type strings (verified against DuckDB v1.5.2 enum_util.cpp / serialization schema).
_LEAF_TREFS = {"BASE_TABLE", "TABLE_FUNCTION", "EMPTY", "COLUMN_DATA", "SHOW_REF"}
_ALL_TREFS = _LEAF_TREFS | {"JOIN", "SUBQUERY", "EXPRESSION_LIST", "PIVOT", "CTE", "DELIM_GET"}


def signature(n):
    """Structural skeleton: keeps query/table structure + arities + join/setop/modifier types;
    WILDCARDS table names and all expression CONTENTS. Complete over every parse-producible node
    type; RAISES on an unexpected type so we notice and extend (rather than degrade silently)."""
    n = _node(n)
    if not isinstance(n, dict):
        raise ValueError(f"signature: expected a node, got {type(n).__name__}")
    t = n.get("type")
    mods = tuple(m.get("type") for m in n.get("modifiers", []))          # ORDER/LIMIT/DISTINCT shape
    if t == "SELECT_NODE":
        ctes = tuple(signature(e["value"]["query"]) for e in n.get("cte_map", {}).get("map", []))
        return ("SEL", ctes, signature(n.get("from_table")), mods,
                len(n.get("select_list") or []), len(where_conjuncts(n.get("where_clause"))),
                len(n.get("group_expressions") or []), bool(n.get("having")), bool(n.get("qualify")))
    if t == "SET_OPERATION_NODE":
        return ("SETOP", n.get("setop_type"), n.get("setop_all"), mods,
                signature(n.get("left")), signature(n.get("right")),
                tuple(signature(c) for c in n.get("children", [])))
    if t == "RECURSIVE_CTE_NODE":
        return ("RCTE", n.get("union_all"), mods, signature(n.get("left")), signature(n.get("right")))
    if t == "CTE_NODE":
        return ("CTEN", mods, signature(n.get("query")), signature(n.get("child")))
    if t == "BASE_TABLE":
        return ("T",)                                    # wildcard the table name
    if t == "JOIN":
        return ("J", n.get("join_type"), n.get("ref_type"),
                signature(n.get("left")), signature(n.get("right")))
    if t == "SUBQUERY":
        return ("SUB", signature(n.get("subquery")))
    if t == "TABLE_FUNCTION":
        return ("TF",)                                   # wildcard the function call
    if t == "EMPTY":
        return ("E",)
    if t == "EXPRESSION_LIST":
        return ("VALUES", len(n.get("values") or []))
    if t == "PIVOT":
        return ("PIV", signature(n.get("source")))
    if t in ("COLUMN_DATA", "SHOW_REF", "CTE", "DELIM_GET"):
        return (t,)
    raise ValueError(f"signature: unhandled node type {t!r}")


def cluster(stmts):
    """Group statement ASTs by structural signature. Returns list of (sig, [indices])."""
    groups = {}
    for i, st in enumerate(stmts):
        groups.setdefault(signature(st["node"]), []).append(i)
    return list(groups.items())


# ---------------------------------------------------------------------------
# anti-unify: mark each node invariant/varying; hole at the minimal divergence
# ---------------------------------------------------------------------------
import copy


def _eqj(a, b):
    """Deep-equal ignoring query_location (positions shift with candidate length)."""
    if isinstance(a, dict) and isinstance(b, dict):
        ka = {k for k in a if k != "query_location"}
        kb = {k for k in b if k != "query_location"}
        return ka == kb and all(_eqj(a[k], b[k]) for k in ka)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(_eqj(x, y) for x, y in zip(a, b))
    return a == b


def _local_align(vals):
    """Can we descend ONE level? True iff every field that DIFFERS across members is a dict child
    or a same-length list-of-dicts (recursable). A differing scalar, list-of-scalars, or a length/
    key mismatch means THIS dict is the minimal divergence -> a hole."""
    v0 = vals[0]
    if not isinstance(v0, dict):
        return False
    keys = {k for k in v0 if k != "query_location"}
    for m in vals:
        if not isinstance(m, dict) or {k for k in m if k != "query_location"} != keys:
            return False
    for k in keys:
        sub = [m[k] for m in vals]
        if all(_eqj(sub[0], s) for s in sub):
            continue                                     # field agrees
        if isinstance(sub[0], dict) and all(isinstance(s, dict) for s in sub):
            continue                                     # dict child differs -> descend
        if (isinstance(sub[0], list) and sub[0] and all(isinstance(x, dict) for x in sub[0])
                and all(isinstance(s, list) and len(s) == len(sub[0]) for s in sub)):
            continue                                     # same-length list-of-dicts -> descend
        return False                                     # scalar / list-of-scalars / mismatch -> hole
    return True


def annotate(members):
    """members: aligned ASTs (a cluster). Returns a copy of members[0] with, on each dict node:
       _var (varies across members) and _hole (minimal varying subtree)."""
    def rec(vals):
        a = copy.deepcopy(vals[0])
        if all(_eqj(vals[0], m) for m in vals):          # invariant subtree
            if isinstance(a, dict):
                a["_var"] = False
            return a
        if _local_align(vals):                           # varying, difference is in children -> descend
            for k in [k for k in a if k != "query_location"]:
                sub = [m[k] for m in vals]
                if all(_eqj(sub[0], s) for s in sub):
                    continue
                if isinstance(a[k], dict):
                    a[k] = rec(sub)
                elif isinstance(a[k], list):
                    a[k] = [rec([m[k][i] for m in vals]) for i in range(len(a[k]))]
            a["_var"] = True
            a["_hole"] = False
            return a
        if isinstance(a, dict):                          # minimal divergence -> hole
            a["_var"] = True
            a["_hole"] = True
        return a
    return rec(members)


def strip(node):
    """Remove annotation keys so the AST can be deparsed."""
    if isinstance(node, dict):
        return {k: strip(v) for k, v in node.items() if k not in ("_var", "_hole")}
    if isinstance(node, list):
        return [strip(x) for x in node]
    return node


def holes(node, path=()):
    """List (path, node) of every _hole in the annotated tree."""
    out = []
    if isinstance(node, dict):
        if node.get("_hole"):
            out.append((path, node))
        for k, v in node.items():
            if k in ("_var", "_hole"):
                continue
            if isinstance(v, dict):
                out += holes(v, path + (k,))
            elif isinstance(v, list):
                for i, x in enumerate(v):
                    out += holes(x, path + (k, i))
    return out


# ---------------------------------------------------------------------------
# pull-up on the AST  (rules 1-7 as rewrites; CTEs inlined; prefix by wrapping)
# ---------------------------------------------------------------------------
def is_var(n):
    """A node is varying iff a hole is inside it. annotate() leaves _var unset on fully-invariant
    subtrees (they weren't descended), so absence == invariant."""
    return isinstance(n, dict) and n.get("_var", False)


# Node CONSTRUCTORS reuse DuckDB's parser (parse a tiny snippet, lift the node) instead of
# hand-writing field sets -- so they stay correct across DuckDB versions.
def _skeleton_select():
    """A fresh empty `SELECT * FROM <ph>` SELECT_NODE (all default fields), from DuckDB."""
    return copy.deepcopy(parse('SELECT * FROM "__ph__"')["node"])


def _base_ref(name):
    """A BASE_TABLE ref to `name`, built by DuckDB's parser."""
    return copy.deepcopy(parse(f'SELECT 1 FROM "{name}"')["node"]["from_table"])


def _pick_where(orig_where, keep_idx):
    """Keep only the conjuncts at `keep_idx` of an existing where_clause -- REUSES DuckDB's own
    conjunction node (slices its children), never hand-builds one. Returns None / a single expr /
    the conjunction with fewer children."""
    conj = where_conjuncts(orig_where)
    kept = [strip(conj[i]) for i in keep_idx]
    if not kept:
        return None
    if len(kept) == 1:
        return kept[0]
    node = strip(copy.deepcopy(orig_where))
    node["children"] = kept                              # reuse the real CONJUNCTION_AND node
    return node


# ---------------------------------------------------------------------------
# GENERAL cut: materialize any invariant FROM (join / subquery / CTE-ref) + invariant WHERE
# ---------------------------------------------------------------------------
def navigate(node, path):
    for k in path:
        node = node[k]
    return node


_QBLOCKS = {"SELECT_NODE", "SET_OPERATION_NODE", "RECURSIVE_CTE_NODE", "CTE_NODE"}


def walk_blocks(node, path=()):
    """Yield (path, node) for EVERY query block anywhere in the tree -- CTE defs, FROM-subqueries,
    setop/recursive-CTE sides, table-function args, pivots, AND scalar subqueries inside expressions.
    Generic (no per-type field list) so it can't miss a block on an arbitrary query."""
    if isinstance(node, dict):
        t = node.get("type")
        if isinstance(t, str) and t in _QBLOCKS:          # ("type" can also hold a LogicalType dict)
            yield path, node
        for k, v in node.items():
            yield from walk_blocks(v, path + (k,))
    elif isinstance(node, list):
        for i, x in enumerate(node):
            yield from walk_blocks(x, path + (i,))


def _cte_names(root):
    return {e["key"] for e in root.get("cte_map", {}).get("map", [])}


def _refs_in(ft, names, out):
    """Collect CTE names referenced (as base tables) inside a from_table subtree."""
    if isinstance(ft, dict):
        if ft.get("type") == "BASE_TABLE" and ft.get("table_name") in names:
            out.add(ft["table_name"])
        for v in ft.values():
            if isinstance(v, dict):
                _refs_in(v, names, out)


def _cte_taint(root, names):
    """A CTE is varying if its definition contains a hole OR it references a varying CTE
    (transitive -- a CTE_SCAN of a varying CTE makes the reader varying). Fixpoint."""
    defs = {e["key"]: e["value"]["query"]["node"] for e in root.get("cte_map", {}).get("map", [])}
    var = {n: is_var(d) for n, d in defs.items()}
    changed = True
    while changed:
        changed = False
        for n, d in defs.items():
            if var[n]:
                continue
            refs = set()
            _refs_in(d, names, refs)                      # also finds refs nested in the def
            _refs_deep(d, names, refs)
            if any(var.get(r) for r in refs):
                var[n] = True
                changed = True
    return var


def _refs_deep(node, names, out):
    """Collect CTE names referenced anywhere in a node (base tables in any clause/subquery)."""
    if isinstance(node, dict):
        if node.get("type") == "BASE_TABLE" and node.get("table_name") in names:
            out.add(node["table_name"])
        for v in node.values():
            _refs_deep(v, names, out)
    elif isinstance(node, list):
        for v in node:
            _refs_deep(v, names, out)


# ---- aggregate detection (uses DuckDB's own catalog, not a hand-coded name list) ---------
_AGG_NAMES = None


def _agg_names():
    global _AGG_NAMES
    if _AGG_NAMES is None:
        rows = _c().execute("SELECT DISTINCT lower(function_name) FROM duckdb_functions() "
                            "WHERE function_type='aggregate'").fetchall()
        _AGG_NAMES = {r[0] for r in rows}
    return _AGG_NAMES


def _is_agg(e):
    """True iff e is an aggregate FUNCTION expression (name in DuckDB's aggregate catalog)."""
    return (is_expr(e) and e.get("class") == "FUNCTION"
            and isinstance(e.get("function_name"), str)
            and e["function_name"].lower() in _agg_names())


_META = ("query_location", "alias", "_var", "_hole")


def _canon(e):
    """Canonical key for an expression: JSON with position/alias/annotation stripped, so the same
    aggregate matches whether it is aliased (in SELECT) or bare (in HAVING)."""
    def clean(x):
        if isinstance(x, dict):
            return {k: clean(v) for k, v in x.items() if k not in _META}
        if isinstance(x, list):
            return [clean(v) for v in x]
        return x
    return json.dumps(clean(e), sort_keys=True)


def _collect_aggs(node, out):
    """Append every TOP-MOST aggregate FUNCTION expr in `node` (do not descend into an aggregate --
    sum(x) is hoisted whole, the x inside it is not a separate hoist)."""
    if isinstance(node, dict):
        if _is_agg(node):
            out.append(node)
            return
        for v in node.values():
            _collect_aggs(v, out)
    elif isinstance(node, list):
        for v in node:
            _collect_aggs(v, out)


# ---- Rule 7: set-operation filter merge -----------------------------------------------------
_SETOPS = {"UNION", "INTERSECT", "EXCEPT"}
_AND_SKEL = None


def _colrefs(node, out):
    """Collect every COLUMN_REF expression node inside `node`."""
    if isinstance(node, dict):
        if node.get("class") == "COLUMN_REF":
            out.append(node)
        for v in node.values():
            _colrefs(v, out)
    elif isinstance(node, list):
        for v in node:
            _colrefs(v, out)


def _pos_map(branch):
    """{canon(bare-column select item) -> output position} for a set-op branch. Only bare COLUMN_REF
    items are pass-through outputs a lifted filter can reference by position."""
    pm = {}
    for j, it in enumerate(branch.get("select_list") or []):
        if isinstance(it, dict) and it.get("class") == "COLUMN_REF":
            pm.setdefault(_canon(it), j)                  # first item exposing a column wins
    return pm


def _has_star(branch):
    return any(isinstance(it, dict) and it.get("class") == "STAR"
               for it in (branch.get("select_list") or []))


def _and(exprs):
    """AND a list of expressions into one node (None if empty, the expr itself if one). Reuses a real
    CONJUNCTION_AND from DuckDB's parser rather than hand-building it."""
    exprs = [e for e in exprs if e is not None]
    if not exprs:
        return None
    if len(exprs) == 1:
        return exprs[0]
    global _AND_SKEL
    if _AND_SKEL is None:
        _AND_SKEL = strip(parse("SELECT 1 FROM t WHERE a AND b")["node"]["where_clause"])
    node = copy.deepcopy(_AND_SKEL)
    node["children"] = [copy.deepcopy(e) for e in exprs]
    return node


def _cols_mappable(conjs, pm):
    """Every COLUMN_REF in these conjuncts maps to a pass-through output position in pm, and none
    contains a nested query block (a subquery's inner columns are not branch columns -> bail)."""
    for c in conjs:
        if any(True for _ in walk_blocks(c)):
            return False
        refs = []
        _colrefs(c, refs)
        if any(_canon(r) not in pm for r in refs):
            return False
    return True


def _try_setop_merge(setop, path, names, cte_var, tainted, members, idxs, con):
    """Rule 7. If a SET_OPERATION_NODE varies ONLY through per-branch WHERE filters, materialize the
    set-op body (branches minus their varying conjuncts) ONCE and apply the pulled filter above it in
    the loop. Returns a cut dict, or None -> the branches fall back to per-branch cuts (equivalent).

    Correctness (per set-op type): INTERSECT pulls both branches' filters and ANDs them (result rows
    are equal in every column, so a right-branch column read at the left's output position is the same
    value); EXCEPT pulls the LEFT filter only (all result rows are left-origin) and needs the right
    branch invariant; UNION pulls a single filter only when both branches' filters are IDENTICAL and
    reference matching output positions (rows are unmatched, so a column must sit at the same position
    in both). Columns the filter tests must be bare pass-through outputs (else the lift is impossible,
    mirroring DuckDB's ProjectSetOperation revert)."""
    if members is None or con is None or not is_var(setop):
        return None
    st = setop.get("setop_type")
    if st not in _SETOPS:
        return None
    if st == "UNION" and setop.get("setop_all"):
        return None                                       # UNION ALL: operator is free -> skip merge
    if setop.get("cte_map", {}).get("map"):
        return None                                       # set-op-level WITH: conservative bail
    left, right = setop.get("left"), setop.get("right")
    if not (isinstance(left, dict) and left.get("type") == "SELECT_NODE"
            and isinstance(right, dict) and right.get("type") == "SELECT_NODE"):
        return None                                       # nested set op / non-SELECT branch
    if _has_star(left) or _has_star(right):
        return None                                       # cannot positionally re-alias a STAR
    mtypes = [m.get("type") for m in setop.get("modifiers", [])]
    if "LIMIT_MODIFIER" in mtypes and "ORDER_MODIFIER" not in mtypes:
        return None                                       # unordered LIMIT -> nondeterministic rows

    def branch_split(br):
        """(inv_idx, var_idx) if the only variation in br is inside its WHERE and no non-WHERE clause
        references a varying CTE; else None."""
        if not all(p and p[0] == "where_clause" for p, _ in holes(br)):
            return None
        outside = set()
        for k, v in br.items():
            if k not in ("where_clause", "_var", "_hole"):
                _refs_deep(v, names, outside)
        if outside & tainted:
            return None
        conj = where_conjuncts(br.get("where_clause"))
        return ([i for i, c in enumerate(conj) if not is_var(c)],
                [i for i, c in enumerate(conj) if is_var(c)])

    lr, rr = branch_split(left), branch_split(right)
    if lr is None or rr is None:
        return None
    linv, lvar = lr
    rinv, rvar = rr
    if st == "EXCEPT" and rvar:
        return None                                       # cannot pull the right filter through EXCEPT
    if not lvar and not rvar:
        return None

    lpos, rpos = _pos_map(left), _pos_map(right)
    for mi in idxs:                                       # per-candidate feasibility (cols differ by cand)
        so = navigate(strip(copy.deepcopy(members[mi])), path)
        lc = where_conjuncts(so["left"].get("where_clause"))
        rc = where_conjuncts(so["right"].get("where_clause"))
        lpred = [lc[i] for i in lvar]
        rpred = [rc[i] for i in rvar]
        if not _cols_mappable(lpred, lpos) or not _cols_mappable(rpred, rpos):
            return None
        if st == "UNION":
            if _canon(_and(lpred)) != _canon(_and(rpred)):
                return None                               # filters must be identical every candidate
            refs = []
            for c in lpred:
                _colrefs(c, refs)
            if any(lpos.get(_canon(r)) != rpos.get(_canon(r)) for r in refs):
                return None                               # ... and reference matching positions

    m0 = strip(copy.deepcopy(members[idxs[0]]))
    so0 = navigate(m0, path)
    deps = set()
    _refs_deep(so0, names, deps)
    cte_entry = {e["key"]: e for e in m0.get("cte_map", {}).get("map", [])}
    dep_entries = [cte_entry[k] for k in cte_entry if k in deps]
    probe = "SELECT * FROM (" + deparse(_cte_stmt(dep_entries, so0)) + ") AS __d LIMIT 0"
    orig_names = [d[0] for d in con.execute(probe).description]
    if len(orig_names) != len(left.get("select_list") or []):
        return None                                       # defensive: output width must line up
    return {"kind": "setop", "path": path, "setop_type": st, "deps": deps,
            "linv": linv, "lvar": lvar, "rinv": rinv, "rvar": rvar,
            "lpos": lpos, "rpos": rpos, "orig_names": orig_names,
            "modifiers": [strip(copy.deepcopy(m)) for m in setop.get("modifiers", [])]}


def _tref_aliases(ft, out):
    """Names a from_table exposes at ITS level: each leaf table-ref's alias AND (for a base table)
    its table name. Recurses JOINs; a SUBQUERY contributes only its own alias (its internals are a
    deeper scope)."""
    if not isinstance(ft, dict):
        return
    t = ft.get("type")
    if t == "JOIN":
        _tref_aliases(ft.get("left"), out)
        _tref_aliases(ft.get("right"), out)
    elif t in _ALL_TREFS:
        if ft.get("alias"):
            out.add(ft["alias"])
        if ft.get("table_name"):
            out.add(ft["table_name"])


def _own_aliases(block, out):
    """Aliases/table-names a query block defines DIRECTLY (its from_table + its own CTE names) -- the
    names its own clauses may reference locally (not counting deeper nested blocks)."""
    _tref_aliases(block.get("from_table"), out)
    for e in block.get("cte_map", {}).get("map", []):
        out.add(e["key"])


def _correlated(B):
    """True iff block B references a column from a scope ENCLOSING B (a correlated reference) -- so
    hoisting B (or moving one of its clauses into a standalone prefix) would drop that outer binding.
    Walks B tracking the scope stack: B's own aliases, plus each nested block's aliases as it is
    entered. A QUALIFIED ref whose qualifier is in none of those in-B scopes must resolve OUTSIDE B.
    (Unqualified refs are left alone: SQL binds them to the innermost scope that has the column, so a
    genuinely-outer one that gets hoisted fails to bind -- a loud error, never a silent wrong result.)"""
    def rec(node, scope):
        if isinstance(node, dict):
            t = node.get("type")
            if isinstance(t, str) and t in _QBLOCKS and node is not B:
                inner = set(scope)
                _own_aliases(node, inner)                 # entering a nested block widens the scope
                return any(rec(v, inner) for v in node.values())
            if node.get("class") == "COLUMN_REF":
                cn = node.get("column_names") or []
                if len(cn) >= 2 and cn[-2] not in scope:
                    return True
            return any(rec(v, scope) for v in node.values())
        if isinstance(node, list):
            return any(rec(v, scope) for v in node)
        return False
    scope0 = set()
    _own_aliases(B, scope0)
    return rec(B, scope0)


def _scalar_subqueries(node, path=()):
    """Yield (path, expr) for every SCALAR subquery EXPRESSION anywhere in the tree (pre-order, so an
    enclosing subquery is seen before one nested inside it)."""
    if isinstance(node, dict):
        if node.get("class") == "SUBQUERY" and node.get("subquery_type") == "SCALAR":
            yield path, node
        for k, v in node.items():
            yield from _scalar_subqueries(v, path + (k,))
    elif isinstance(node, list):
        for i, x in enumerate(node):
            yield from _scalar_subqueries(x, path + (i,))


def find_cuts(root_ann, members=None, cluster_idxs=None, con=None):
    """Each cut = a varying block B whose from_table F is invariant. Materialize F (+ B's invariant
    WHERE conjuncts) as a prefix; B reads it in the loop. Rules 1 (WHERE split) + the whole-invariant
    FROM (joins/subqueries/CTEs = rules 3-7 automatic). Aggregate/DISTINCT above the FROM normally stay
    in the loop (hard stop) EXCEPT the invariant-aggregate hoist below. Guard: only cut when F is a
    JOIN/SUBQUERY/CTE-ref or there is an invariant WHERE (a bare base table with no filter is not worth
    materializing). Rule 7 (set-op filter merge) fires only when `members`+`con` are supplied."""
    names = _cte_names(root_ann)
    cte_var = _cte_taint(root_ann, names)
    tainted = {n for n, v in cte_var.items() if v}

    def f_invariant(F, ftype):
        # F is invariant iff it has no hole AND it references no candidate-varying CTE. A direct
        # base-table ref to a CTE is invariant iff that CTE's def is; a JOIN/SUBQUERY that CONTAINS a
        # ref to a varying CTE is varying too (the JOIN node itself is hole-free, so is_var misses it).
        is_cte_ref = ftype == "BASE_TABLE" and F.get("table_name") in names
        if is_cte_ref:
            return not cte_var.get(F["table_name"], True)
        if is_var(F):
            return False
        refs = set()
        _refs_deep(F, names, refs)
        return not any(cte_var.get(r) for r in refs)      # varying if F reads any varying CTE

    cuts = []
    skip = set()                                          # branch subtrees claimed by a set-op merge
    for path, B in walk_blocks(root_ann):
        if any(path[:len(p)] == p for p in skip):
            continue
        if _correlated(B):
            continue                                      # B references an outer scope (correlated) ->
            #  hoisting it standalone would drop that outer binding. Uncorrelated subqueries pass.
        if B.get("type") == "SET_OPERATION_NODE":
            cut = _try_setop_merge(B, path, names, cte_var, tainted, members, cluster_idxs, con)
            if cut is not None:
                cuts.append(cut)
                skip.add(path + ("left",))
                skip.add(path + ("right",))
            continue
        if B.get("type") != "SELECT_NODE" or not is_var(B):
            # find_cuts acts ONLY on SELECT_NODE (from/agg cuts) and SET_OPERATION_NODE (above).
            # CTE_NODE / RECURSIVE_CTE_NODE blocks are skipped HERE: they are just wrappers whose
            # query bodies (SELECT / SET-OP) are yielded as their own blocks and cut separately, and
            # an invariant CTE referenced by a cut is materialized via that cut's `deps`. (They stay
            # in _QBLOCKS because _correlated / _cols_mappable still need them as scope boundaries.)
            continue
        F = B.get("from_table")
        if not isinstance(F, dict):
            continue
        ftype = F.get("type")
        if ftype not in _ALL_TREFS:
            raise ValueError(f"find_cuts: unhandled from-table type {ftype!r}")
        is_cte_ref = ftype == "BASE_TABLE" and F.get("table_name") in names
        if not f_invariant(F, ftype):
            continue
        conj = where_conjuncts(B.get("where_clause"))
        inv_idx = [i for i, c in enumerate(conj) if not is_var(c)]
        var_idx = [i for i, c in enumerate(conj) if is_var(c)]
        deps = set()
        _refs_in(F, names, deps)

        # ---- RULE: invariant-aggregate hoist -----------------------------------------------
        # If the entire aggregation (FROM, WHERE, GROUP BY, SELECT list, modifiers) is loop-invariant
        # and only HAVING varies, materialize the grouped aggregate ONCE (one row per group) and turn
        # the varying HAVING into a WHERE over that prefix. Provably equivalent -- HAVING is by
        # definition a post-aggregation filter, and filtering the materialized groups yields the same
        # rows. ROBUST gate (no hand-coded per-clause allowlist that could miss a field):
        #   (1) the ONLY structural variation (hole) anywhere in B is inside its HAVING, AND
        #   (2) nothing OUTSIDE HAVING references a candidate-varying CTE (such a reference is
        #       hole-free -- the text `FROM d` is identical -- yet the value varies with d's def).
        # Together these prove every clause but HAVING is loop-invariant. Conservatively bail on
        # QUALIFY / TABLESAMPLE (would need extra handling); bailing only forgoes the optimization.
        group = B.get("group_expressions") or []
        aggregating = bool(group) or _has_agg(B.get("select_list"))
        hs = holes(B)
        only_having = bool(hs) and all(p and p[0] == "having" for p, _ in hs)
        outside_refs = set()
        for k, v in B.items():
            if k not in ("having", "_var", "_hole"):
                _refs_deep(v, names, outside_refs)
        no_tainted_ref = not (outside_refs & tainted)
        if (aggregating and only_having and no_tainted_ref
                and not B.get("qualify") and not B.get("sample")):
            cuts.append({"kind": "agg", "path": path, "inv_idx": inv_idx, "deps": deps})
            continue

        # ---- RULE: materialize the invariant FROM (+ invariant WHERE) of a varying block --------
        # worth materialising? a JOIN/SUBQUERY/CTE-ref/table-func/values, OR any invariant WHERE.
        # A bare base table with no invariant filter is not worth a prefix.
        worth = ftype != "BASE_TABLE" or is_cte_ref or inv_idx
        if not worth:
            continue
        cuts.append({"kind": "from", "path": path, "inv_idx": inv_idx,
                     "var_idx": var_idx, "deps": deps})

    # ---- RULE 2b: hoist an invariant, uncorrelated SCALAR subquery into its own 1-row prefix -------
    # A varying block may carry a scalar subquery that never changes across candidates (e.g. a global
    # (SELECT avg(price) FROM sales)). A from-cut can't capture it when the block's own FROM is a bare
    # base table; here we lift JUST that subquery into a 1-row prefix and reference it in the loop.
    # Guards (each -> skip, always leaves an equivalent rewrite): the subquery must be hole-free, read
    # no varying CTE, be UNcorrelated (else hoisting drops an outer binding), read a real table, and
    # not sit inside a region another cut already claimed (a set-op branch or a cut block's subtree).
    claimed = [c["path"] for c in cuts]
    accepted = []
    for spath, sq in _scalar_subqueries(root_ann):
        if any(spath[:len(p)] == p for p in skip):
            continue
        if any(spath[:len(p)] == p for p in claimed):
            continue
        if any(spath[:len(p)] == p for p in accepted):        # nested in an already-hoisted subquery
            continue
        if is_var(sq):                                        # the subquery itself varies
            continue
        inner = sq.get("subquery", {}).get("node")
        if not isinstance(inner, dict):
            continue
        F = inner.get("from_table")
        if not isinstance(F, dict) or F.get("type") == "EMPTY":
            continue                                          # constant subquery -> nothing to hoist
        refs = set()
        _refs_deep(inner, names, refs)
        if any(cte_var.get(r) for r in refs):                 # reads a candidate-varying CTE
            continue
        if _correlated(inner):                                # references an enclosing scope
            continue
        cuts.append({"kind": "scalar", "path": spath, "deps": refs})
        accepted.append(spath)
    return cuts


def _has_agg(node):
    out = []
    _collect_aggs(node, out)
    return bool(out)


# ---------------------------------------------------------------------------
# emit + verify (general)
# ---------------------------------------------------------------------------
def _from_aliases(ft, out):
    """Every TOP-LEVEL table alias exposed by a from_table (recurse only through JOIN; a leaf
    table-ref of ANY type contributes its alias). Complete over all table-ref types; RAISES on an
    unexpected one. These are the qualifiers to strip once the FROM is a flat prefix table."""
    if not isinstance(ft, dict):
        return
    t = ft.get("type")
    if t == "JOIN":
        _from_aliases(ft.get("left"), out)
        _from_aliases(ft.get("right"), out)
    elif t in _ALL_TREFS:                                 # leaf: BASE_TABLE / SUBQUERY / TF / ...
        out.add(ft.get("alias") or ft.get("table_name") or "")
    else:
        raise ValueError(f"_from_aliases: unhandled from-table type {t!r}")


def _drop_qual(node, aliases):
    """Rewrite COLUMN_REF [alias, col] -> [col] when alias is a materialized-away table alias."""
    if isinstance(node, dict):
        if node.get("class") == "COLUMN_REF":
            cn = node.get("column_names", [])
            if len(cn) == 2 and cn[0] in aliases:
                node["column_names"] = [cn[1]]
        for v in node.values():
            _drop_qual(v, aliases)
    elif isinstance(node, list):
        for x in node:
            _drop_qual(x, aliases)


def _cte_stmt(dep_entries, body):
    """Statement: WITH <deps> <body>. dep_entries are CLONED cte_map entries (reuse DuckDB's own
    entry structure -- aliases/materialized/key_targets/query -- not hand-written)."""
    body = copy.deepcopy(body)
    body["cte_map"] = {"map": [copy.deepcopy(e) for e in dep_entries]}
    return {"node": body}


_B_CLAUSES = ("select_list", "where_clause", "group_expressions", "having", "qualify")


def _flat(q, c):
    """Flat prefix column name for a FROM reference. Qualified `a.region` -> "a.region" (stays
    distinct, collision-free even for a self-join); bare `region` -> "region"."""
    return f"{q}.{c}" if q else c


def _frefs(node, aliases, out):
    """Collect (qualifier|None, col) COLUMN_REFs that resolve to the materialized FROM: qualified
    by one of the FROM's table aliases, or a bare column."""
    if isinstance(node, dict):
        if node.get("class") == "COLUMN_REF":
            cn = node.get("column_names") or []
            if len(cn) >= 2 and cn[-2] in aliases:
                out.add((cn[-2], cn[-1]))
            elif len(cn) == 1:
                out.add((None, cn[-1]))
        for v in node.values():
            _frefs(v, aliases, out)
    elif isinstance(node, list):
        for x in node:
            _frefs(x, aliases, out)


def _reflat(node, aliases):
    """Rewrite a qualified FROM ref `a.region` -> the single flat name `a.region` (the prefix table
    is now flat). Bare refs and refs to other scopes are left unchanged."""
    if isinstance(node, dict):
        if node.get("class") == "COLUMN_REF":
            cn = node.get("column_names") or []
            if len(cn) >= 2 and cn[-2] in aliases:
                node["column_names"] = [_flat(cn[-2], cn[-1])]
        for v in node.values():
            _reflat(v, aliases)
    elif isinstance(node, list):
        for x in node:
            _reflat(x, aliases)


def _col(name):
    """A bare COLUMN_REF to `name` (no alias), built by DuckDB's parser."""
    c = copy.deepcopy(parse(f'SELECT "{name}" AS __x')["node"]["select_list"][0])
    c["alias"] = ""
    return strip(c)


def _aliased_col(name, alias):
    """A COLUMN_REF to `name` output under `alias` (restores a set-op's original output name)."""
    c = _col(name)
    c["alias"] = alias
    return c


def _remap_cols(node, pm):
    """Copy of `node` with each COLUMN_REF whose canon is in pm rewritten to the positional prefix
    column __c<pos> (Rule 7). All referenced columns are guaranteed present in pm by find_cuts."""
    if isinstance(node, dict):
        if node.get("class") == "COLUMN_REF" and _canon(node) in pm:
            return _col(f"__c{pm[_canon(node)]}")
        return {k: _remap_cols(v, pm) for k, v in node.items()}
    if isinstance(node, list):
        return [_remap_cols(v, pm) for v in node]
    return node


def _rewrite_agg(node, agg_map, grp_map):
    """Return a rewritten COPY of `node`: every aggregate expr -> a ref to its materialized prefix
    column (agg_map[canon]); every subtree equal to a GROUP key -> a ref to its prefix column
    (grp_map[canon]). Aggregates take priority and are not descended into."""
    if isinstance(node, dict):
        if _is_agg(node):
            k = _canon(node)
            if k not in agg_map:
                raise ValueError(f"agg-hoist: aggregate {node.get('function_name')!r} not materialized")
            return _col(agg_map[k])
        if is_expr(node):
            k = _canon(node)
            if k in grp_map:
                return _col(grp_map[k])
        return {kk: _rewrite_agg(v, agg_map, grp_map) for kk, v in node.items()}
    if isinstance(node, list):
        return [_rewrite_agg(v, agg_map, grp_map) for v in node]
    return node


def _agg_prepare(members, idxs, cut, con):
    """Build the aggregate-hoist prefix for one cut: SELECT <group keys AS __grpN>, <every distinct
    aggregate (union over all candidates' SELECT/HAVING/modifiers) AS __aggN> FROM F WHERE <inv where>
    GROUP BY <group keys>. Returns {sql, grp_map, agg_map, names} where the maps send a canonical
    expression to its prefix column and `names` are B's original output column names (to preserve)."""
    m0 = strip(copy.deepcopy(members[idxs[0]]))
    B0 = navigate(m0, cut["path"])
    cte_entry = {e["key"]: e for e in m0.get("cte_map", {}).get("map", [])}
    deps = [cte_entry[k] for k in cte_entry if k in cut["deps"]]   # keep cte_map (dep) order
    group = [copy.deepcopy(g) for g in (B0.get("group_expressions") or [])]

    grp_map, prefix_items = {}, []
    for j, g in enumerate(group):
        nm = f"__grp{j}"
        grp_map[_canon(g)] = nm
        it = copy.deepcopy(g)
        it["alias"] = nm
        prefix_items.append(it)

    agg_map, seen = {}, []
    for mi in idxs:                                       # union of aggregates over ALL candidates
        Bm = navigate(strip(copy.deepcopy(members[mi])), cut["path"])
        cand = []
        _collect_aggs(Bm.get("select_list"), cand)
        _collect_aggs(Bm.get("having"), cand)
        _collect_aggs(Bm.get("modifiers"), cand)
        for a in cand:
            k = _canon(a)
            if k not in agg_map:
                nm = f"__agg{len(seen)}"
                seen.append(k)
                agg_map[k] = nm
                it = copy.deepcopy(a)
                it["alias"] = nm
                prefix_items.append(it)

    body = _skeleton_select()
    body["from_table"] = copy.deepcopy(B0["from_table"])
    body["where_clause"] = _pick_where(B0.get("where_clause"), cut["inv_idx"])
    # reuse B0's full GROUP structure (expressions + grouping sets + handling), not just the exprs
    body["group_expressions"] = copy.deepcopy(B0.get("group_expressions") or [])
    body["group_sets"] = copy.deepcopy(B0.get("group_sets") or [])
    body["aggregate_handling"] = B0.get("aggregate_handling", "STANDARD_HANDLING")
    body["having"] = None
    body["select_list"] = prefix_items
    sql = deparse(_cte_stmt(deps, body))

    names = None
    if con is not None:                                   # B0's output names (wrap: it may carry LIMIT)
        probe = "SELECT * FROM (" + deparse(_cte_stmt(deps, B0)) + ") AS __d LIMIT 0"
        names = [d[0] for d in con.execute(probe).description]
    return {"sql": sql, "grp_map": grp_map, "agg_map": agg_map, "names": names}


def _agg_rewrite_loop(B, pname, st):
    """Rewrite a block B in the loop to read the aggregate-hoist prefix `pname`: SELECT list and
    HAVING have their aggregates/group-keys replaced by prefix columns; HAVING becomes the WHERE;
    GROUP BY is dropped (the prefix already grouped). Original output names are preserved."""
    sl = B.get("select_list") or []
    new = []
    for i, it in enumerate(sl):
        r = _rewrite_agg(it, st["agg_map"], st["grp_map"])
        r["alias"] = st["names"][i] if st["names"] is not None else it.get("alias", "")
        new.append(r)
    B["select_list"] = new
    hv = B.get("having")
    B["where_clause"] = _rewrite_agg(hv, st["agg_map"], st["grp_map"]) if hv else None
    B["having"] = None
    B["group_expressions"] = []
    B["group_sets"] = []                                  # else ToString indexes a now-empty vector
    if B.get("modifiers"):
        B["modifiers"] = _rewrite_agg(B["modifiers"], st["agg_map"], st["grp_map"])
    B["from_table"] = _base_ref(pname)


def emit(members, cuts, cluster_idxs, con=None):
    """Return (prefix_sqls {name: sql}, loop_sqls [per member]). Prefix materialises each cut's
    invariant FROM (+ its invariant WHERE); the loop reads that flat table -- a qualified ref
    `a.col` becomes a flat column `"a.col"`, so self-joins / duplicate names stay distinct. When
    `con` is given the prefix projects ONLY the columns the loop uses (rule 2) -- the MINIMUM for
    correctness: the union over all candidates of the columns the loop reads. Without con -> SELECT *."""
    pnames = [f"_pfx{ci}" for ci in range(len(cuts))]
    # agg-hoist cuts: prefix is fully determined by the members (built once, up front).
    agg_state = [_agg_prepare(members, cluster_idxs, cut, con) if cut.get("kind") == "agg" else None
                 for cut in cuts]
    # ---- build the loops, collecting the (qualifier,col) refs each `from` prefix is read for ----
    loop_sqls, needed = [], [set() for _ in cuts]
    for mi in cluster_idxs:
        node = strip(copy.deepcopy(members[mi]))
        for ci, cut in enumerate(cuts):
            if cut.get("kind") == "setop":
                setop = navigate(node, cut["path"])
                lc = where_conjuncts(setop["left"].get("where_clause"))
                rc = where_conjuncts(setop["right"].get("where_clause"))
                lpred = _and([_remap_cols(lc[i], cut["lpos"]) for i in cut["lvar"]])
                rpred = _and([_remap_cols(rc[i], cut["rpos"]) for i in cut["rvar"]])
                if cut["setop_type"] == "INTERSECT":
                    combined = _and([p for p in (lpred, rpred) if p is not None])
                else:                                     # UNION (left ==_ right) / EXCEPT (left only)
                    combined = lpred
                repl = _skeleton_select()
                repl["from_table"] = _base_ref(pnames[ci])
                repl["select_list"] = [_aliased_col(f"__c{j}", cut["orig_names"][j])
                                       for j in range(len(cut["orig_names"]))]
                repl["where_clause"] = combined
                repl["modifiers"] = copy.deepcopy(cut["modifiers"])
                if cut["path"] == ():
                    node = repl
                else:
                    navigate(node, cut["path"][:-1])[cut["path"][-1]] = repl
                continue
            if cut.get("kind") == "scalar":
                sub = navigate(node, cut["path"])             # this candidate's copy of the subquery
                repl = parse(f'SELECT (SELECT "__v" FROM "{pnames[ci]}")')["node"]["select_list"][0]
                repl["alias"] = sub.get("alias", "")          # preserve the original output name
                parent = navigate(node, cut["path"][:-1])     # list (select item) or dict (nested expr)
                parent[cut["path"][-1]] = repl
                continue
            B = navigate(node, cut["path"])
            if cut.get("kind") == "agg":
                _agg_rewrite_loop(B, pnames[ci], agg_state[ci])
                continue
            aliases = set()
            _from_aliases(B["from_table"], aliases)
            orig_where = B.get("where_clause")
            for key in _B_CLAUSES:                        # collect BEFORE flattening
                _frefs(B.get(key), aliases, needed[ci])
            B["from_table"] = _base_ref(pnames[ci])
            B["where_clause"] = _pick_where(orig_where, cut["var_idx"])
            for key in _B_CLAUSES:                        # flatten qualified refs to the flat prefix
                _reflat(B.get(key), aliases)
        node["cte_map"]["map"] = [e for e in node.get("cte_map", {}).get("map", [])
                                  if _referenced(node, e["key"], skip=e)]
        loop_sqls.append(deparse({"node": node}))
    # ---- build the prefixes, projecting only `needed` (the minimum) ----
    m0 = strip(copy.deepcopy(members[cluster_idxs[0]]))
    cte_entry = {e["key"]: e for e in m0.get("cte_map", {}).get("map", [])}
    prefix_sqls = {}
    for ci, cut in enumerate(cuts):
        if cut.get("kind") == "agg":
            prefix_sqls[pnames[ci]] = agg_state[ci]["sql"]
            continue
        if cut.get("kind") == "setop":
            pfx = copy.deepcopy(navigate(m0, cut["path"]))
            pfx["modifiers"] = []                          # ORDER/LIMIT go above the filter, in the loop
            pfx["left"]["where_clause"] = _pick_where(pfx["left"].get("where_clause"), cut["linv"])
            pfx["right"]["where_clause"] = _pick_where(pfx["right"].get("where_clause"), cut["rinv"])
            for j, it in enumerate(pfx["left"]["select_list"]):
                it["alias"] = f"__c{j}"                    # positional output names, restored in loop
            dep_entries = [cte_entry[k] for k in cte_entry if k in cut["deps"]]
            prefix_sqls[pnames[ci]] = deparse(_cte_stmt(dep_entries, pfx))
            continue
        if cut.get("kind") == "scalar":
            sub = navigate(m0, cut["path"])                  # invariant across candidates -> use m0's
            inner = copy.deepcopy(sub["subquery"]["node"])
            inner["select_list"][0]["alias"] = "__v"         # stable single output column
            dep_entries = [cte_entry[k] for k in cte_entry if k in cut["deps"]]
            own = inner.get("cte_map", {}).get("map", [])    # keep the subquery's OWN WITH, deps first
            inner["cte_map"] = {"map": [copy.deepcopy(e) for e in dep_entries]
                                + [copy.deepcopy(e) for e in own]}
            prefix_sqls[pnames[ci]] = deparse({"node": inner})
            continue
        B0 = navigate(m0, cut["path"])
        body = _skeleton_select()                        # SELECT * FROM __ph__ (DuckDB-built)
        body["from_table"] = copy.deepcopy(B0["from_table"])
        body["where_clause"] = _pick_where(B0.get("where_clause"), cut["inv_idx"])
        deps = [cte_entry[k] for k in cte_entry if k in cut["deps"]]   # keep cte_map (dep) order
        pairs = needed[ci]
        if con is not None and pairs:
            have = set(d[0] for d in con.execute(deparse(_cte_stmt(deps, body))
                                                 + " LIMIT 0").description)
            proj = [(q, c) for (q, c) in sorted(pairs, key=lambda x: (x[0] or "", x[1]))
                    if q is not None or c in have]       # bare refs must be real prefix columns
            if proj:                                     # (empty -> keep * as a safety net)
                sel = ", ".join((f'"{q}"."{c}" AS "{_flat(q, c)}"' if q else f'"{c}"') for q, c in proj)
                body["select_list"] = parse(f'SELECT {sel} FROM "__ph__"')["node"]["select_list"]
        prefix_sqls[pnames[ci]] = deparse(_cte_stmt(deps, body))
    return prefix_sqls, loop_sqls


def _referenced(node, name, skip=None):
    """Is CTE `name` referenced anywhere in node (excluding its own definition `skip`)?"""
    found = [False]

    def rec(x, in_skip):
        if found[0]:
            return
        if isinstance(x, dict):
            if x is skip:
                return
            if x.get("type") == "BASE_TABLE" and x.get("table_name") == name:
                found[0] = True
                return
            for v in x.values():
                rec(v, in_skip)
        elif isinstance(x, list):
            for v in x:
                rec(v, in_skip)
    rec(node, False)
    return found[0]


def verify(con, originals, loop_sqls, prefix_sqls, tol=1e-6):
    """Materialise prefixes; compare each rewritten loop query to the original with float tolerance."""
    for pn, sql in prefix_sqls.items():
        con.execute(f'CREATE OR REPLACE TABLE "{pn}" AS {sql}')
    ok = 0
    for o, l in zip(originals, loop_sqls):
        try:
            ro, rl = con.execute(o).fetchall(), con.execute(l).fetchall()
        except Exception:
            continue
        if len(ro) != len(rl):
            continue
        good = all(_row_eq(a, b, tol) for a, b in zip(sorted(map(str, ro)), sorted(map(str, rl)))) \
            if False else _multiset_eq(ro, rl, tol)
        ok += good
    return ok, len(loop_sqls)


def _num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _multiset_eq(ra, rb, tol):
    if len(ra) != len(rb):
        return False

    def key(row):
        return tuple(("n", round(_num(v), 6)) if _num(v) is not None else ("s", v) for v in row)
    from collections import Counter
    return Counter(key(r) for r in ra) == Counter(key(r) for r in rb)


# ---------------------------------------------------------------------------
# top-level driver
# ---------------------------------------------------------------------------
def run(script_path, con=None, verify_db=False):
    """Full pipeline for a con.loop script. Returns per-cluster {prefixes, loops, n, cuts},
    and (if verify_db) the equivalence count against a DB already loaded on `con`."""
    import cluster_shapes as cs
    if con is not None:
        globals()["_con"] = con
    cap = cs.capture_loop(script_path)
    asgs = list(assignments(cap["kw"], where=cap.get("where"), distinct=cap.get("distinct", False)))
    originals = [render(cap["template"], a) for a in asgs]
    members = [parse(o)["node"] for o in originals]
    out = []
    for sig, idxs in cluster([{"node": m} for m in members]):
        tmpl = annotate([members[i] for i in idxs])
        cuts = find_cuts(tmpl, members, idxs, con)
        prefixes, loops = emit(members, cuts, idxs, con=con)
        rec = {"n": len(idxs), "cuts": len(cuts), "prefixes": prefixes, "loops": loops}
        if verify_db and con is not None:
            rec["equiv"] = verify(con, [originals[i] for i in idxs], loops, prefixes)
        out.append(rec)
    return out


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="AST-based cluster_shapes + pullup")
    ap.add_argument("script")
    args = ap.parse_args()
    for i, cl in enumerate(run(args.script)):
        print(f"\n=== cluster {i}  (x{cl['n']})  {cl['cuts']} prefix cut(s) ===")
        for name, sql in cl["prefixes"].items():
            print(f"\n[PREFIX {name}]\n  {sql}")
        print(f"\n[LOOP query, candidate 0]\n  {cl['loops'][0]}")
