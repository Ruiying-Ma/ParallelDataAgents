"""Placeholder pull-up on a cluster's unoptimized-logical-plan tree.

Input: one cluster's member plans (all share structure) + their assignments + the hole names
(exposed by cluster_shapes.analyze). We build an ANNOTATED tree where each FILTER / PROJECTION is
broken into per-conjunct / per-item taint (a conjunct is *tainted* iff it differs across members),
then apply rules 1-8 to a fixpoint so the maximal invariant subtree sinks to the bottom.

Output: (restructured_tree, prefix_subtrees) -- prefix_subtrees are the maximal `taint == False`
subtrees (what a later step materializes). SQL emission is NOT done here.

Rules (1 and 3-8 mirror DuckDB's FilterPullup exactly; 2 is our equivalence-preserving addition):
  1 filter_split          : partition a FILTER's conjuncts into invariant + tainted (AND-decomp).
  2 projection_split      : partition a PROJECTION's items into invariant + tainted (ours).
  3 pullup_filter         : a tainted FILTER below another FILTER -> swap (filters commute).
  4 pullup_projection     : a tainted FILTER below a PROJECTION -> lift above it (cols must survive).
  5 pullup_from_left      : a tainted FILTER on the LEFT input of a LEFT/SEMI/ANTI join -> lift
                            (RIGHT side forbidden: preserves outer-join NULL semantics).
  6 pullup_both_side      : a tainted FILTER on either input of a CROSS_PRODUCT -> lift.
  7 pullup_set_operation  : a tainted FILTER on a set-op input -> lift only if identical on BOTH.
  8 inner_join_to_filter  : a tainted INNER-join Condition -> FILTER over CROSS_PRODUCT (then 6).
Aggregates carrying a hole are a hard stop -- there is no aggregate pull-up.
"""

import json
from cluster_shapes import explaining_holes

_JOIN = {"COMPARISON_JOIN", "DELIM_JOIN", "ANY_JOIN", "ASOF_JOIN"}
_OUTER = {"LEFT", "SEMI", "ANTI"}                       # right-side pullup forbidden
_SETOP = {"UNION", "EXCEPT", "INTERSECT"}


# ---------------------------------------------------------------------------
# build the annotated tree from the member plans
# ---------------------------------------------------------------------------
def _member_items(ei, key):
    """One member's extra_info[key] normalised to a list of item strings."""
    v = ei.get(key)
    if v is None:
        return []
    return [str(x) for x in v] if isinstance(v, list) else [str(v)]


def _split_items(per_member_lists, assigns, holes, cols_per_member=None, binds_per_member=None):
    """Per-position taint across members. Returns a list of items, or None if the item COUNT
    differs across members (can't align -> caller treats the whole node as tainted).
    Each item also carries `cols` = the union, over members, of the columns that item reads
    (from DuckDB's bound tree via the extension -- not text-parsed)."""
    lens = {len(m) for m in per_member_lists}
    if len(lens) != 1:
        return None
    n = lens.pop()
    out = []
    for i in range(n):
        texts = [m[i] for m in per_member_lists]
        bnds = [(bm[i] if bm and i < len(bm) else None)
                for bm in (binds_per_member or [None] * len(per_member_lists))]
        ids = [t + "\x00" + json.dumps(b) for t, b in zip(texts, bnds)]   # identity = text + binding
        cols = sorted({c for m in (cols_per_member or [])
                       if i < len(m) for c in (m[i] or [])})
        # union over members of the column BINDINGS ("table_idx.col_idx") this item reads -- the
        # form the C++ pull-up matches against the deserialized plan's ColumnBindings (rule 2).
        col_binds = sorted({bb for b in bnds if b for bb in b})
        if len(set(ids)) == 1:
            out.append({"text": texts[0], "tainted": False, "holes": [], "cols": cols,
                        "col_binds": col_binds})
        else:
            out.append({"text": None, "tainted": True,
                        "holes": explaining_holes(ids, assigns, holes),
                        "members": texts, "cols": cols, "col_binds": col_binds})
    return out


def annotate(plans, assigns, holes):
    """Align the member plans into one annotated tree."""
    def merge(nodes):
        op = nodes[0]["name"]
        node = {"op": op,
                "children": [merge(list(g)) for g in zip(*[n.get("children", []) for n in nodes])]}
        eis = [n.get("extra_info") or {} for n in nodes]
        if op in ("FILTER", "PROJECTION"):
            per_expr = [_member_items(ei, "Expressions") for ei in eis]
            cols_per_member = [n.get("columns") or [] for n in nodes]
            binds_per_member = [(n.get("binds") or {}).get("Expressions") for n in nodes]
            items = _split_items(per_expr, assigns, holes, cols_per_member, binds_per_member)
            node["items"] = items
            node["local_taint"] = items is None or any(it["tainted"] for it in items)
        else:
            keys = {}
            local = False
            tainted_cols = set()                              # union over members of a tainted key's
            for k in set().union(*[set(ei) for ei in eis]):   # column BINDINGS (e.g. AGGREGATE Groups)
                clean = [json.dumps(ei.get(k)) for ei in eis]
                aug = [clean[j] + "\x00" + json.dumps((nodes[j].get("binds") or {}).get(k))
                       for j in range(len(eis))]                # fold in bindings (alias-proof)
                if len(set(aug)) == 1:
                    keys[k] = {"fixed": json.loads(clean[0])}
                else:
                    keys[k] = {"tainted": True, "holes": explaining_holes(aug, assigns, holes)}
                    local = True
                    for j in range(len(eis)):
                        bk = (nodes[j].get("binds") or {}).get(k)   # per-item [ [bindings], ... ]
                        for item_binds in (bk or []):
                            for b in (item_binds or []):
                                tainted_cols.add(b)
            node["keys"] = keys
            node["tainted_cols"] = sorted(tainted_cols)
            node["local_taint"] = local
        return node
    return merge(plans)


def mark_taint(node):
    """taint = this node varies OR any descendant varies. Derives the local part from the actual
    items/keys (robust to stale local_taint after rewrites)."""
    if node.get("items") is not None:
        local = any(it["tainted"] for it in node["items"])
    elif node.get("keys"):
        local = any("tainted" in kv for kv in node["keys"].values())
    else:
        local = node.get("local_taint", False)
    node["local_taint"] = local
    node["taint"] = local or any(mark_taint(c) for c in node["children"])
    return node["taint"]


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def _mk(op, children, items=None, keys=None, local=False):
    n = {"op": op, "children": children, "local_taint": local}
    if items is not None:
        n["items"] = items
    if keys is not None:
        n["keys"] = keys
    return n


def _cols_of(items):
    """Columns read by a set of (tainted) items -- union of each item's `cols`, which came from
    DuckDB's BOUND expression tree (BoundColumnRefExpression only) via the waddle extension. No
    text parsing: constants ('Women'), casts (INTEGER), and function names can't leak in."""
    cols = set()
    for it in items:
        cols.update(it.get("cols", []))
    return sorted(cols)


# ---------------------------------------------------------------------------
# the eight rules -- each: node -> (node, changed)
# ---------------------------------------------------------------------------
def rule1_filter_split(n):
    if n["op"] == "FILTER" and n.get("items") is not None:
        tainted = [it for it in n["items"] if it["tainted"]]
        fixed = [it for it in n["items"] if not it["tainted"]]
        if tainted and fixed:
            lower = _mk("FILTER", n["children"], items=fixed, local=False)
            upper = _mk("FILTER", [lower], items=tainted, local=True)
            return upper, True
    return n, False


def rule2_projection_split(n):
    if n["op"] == "PROJECTION" and n.get("items") is not None:
        tainted = [it for it in n["items"] if it["tainted"]]
        # only split fixed items that are NOT already passthrough (else we'd re-split forever)
        movable = [it for it in n["items"] if not it["tainted"] and not it.get("passthrough")]
        if tainted and movable:
            passthrough = lambda text: {"text": text, "tainted": False, "holes": [], "passthrough": True}
            # lower (prefix): the movable fixed items + the columns the tainted items read
            lower = _mk("PROJECTION", n["children"],
                        items=movable + [passthrough(c) for c in _cols_of(tainted)], local=False)
            # upper (loop): tainted items + the fixed items now as passthrough refs -> won't re-split
            upper = _mk("PROJECTION", [lower],
                        items=[passthrough(it["text"]) for it in movable] + tainted, local=True)
            return upper, True
    return n, False


def _is_tainted_filter(n):
    return (n["op"] == "FILTER" and n.get("items") is not None
            and any(it["tainted"] for it in n["items"]))


def _child_is_tainted_filter(n, idx):
    return len(n["children"]) > idx and _is_tainted_filter(n["children"][idx])


def rule3_pullup_filter(n):
    # tainted FILTER below a FILTER -> swap (filters commute)
    if n["op"] == "FILTER" and _child_is_tainted_filter(n, 0) and not n.get("local_taint"):
        inv, tnt = n, n["children"][0]
        new_inv = _mk("FILTER", tnt["children"], items=inv["items"], local=False)
        new_tnt = _mk("FILTER", [new_inv], items=tnt["items"], local=True)
        return new_tnt, True
    return n, False


def rule4_pullup_projection(n):
    # tainted FILTER below a PROJECTION -> lift filter above (guard: cols survive the projection)
    if n["op"] == "PROJECTION" and _child_is_tainted_filter(n, 0):
        proj, filt = n, n["children"][0]
        # guard: every column the filter reads is produced by the projection's outputs
        out_cols = {it["text"] for it in (proj.get("items") or []) if it.get("text")}
        need = set(_cols_of([it for it in filt["items"] if it["tainted"]]))
        if need and not need.issubset(out_cols):
            return n, False                            # would lose columns -> illegal
        new_proj = _mk("PROJECTION", filt["children"], items=proj["items"], local=False)
        new_filt = _mk("FILTER", [new_proj], items=filt["items"], local=True)
        return new_filt, True
    return n, False


def rule5_pullup_from_left(n):
    # tainted FILTER on the LEFT input of a join -> lift; RIGHT side forbidden for outer/semi/anti
    if n["op"] in _JOIN:
        jt = (n.get("keys", {}).get("Join Type", {}) or {}).get("fixed", "INNER")
        if _child_is_tainted_filter(n, 0):             # left input
            filt = n["children"][0]
            new_join = _mk(n["op"], [filt["children"][0]] + n["children"][1:],
                           keys=n.get("keys"), local=n.get("local_taint", False))
            return _mk("FILTER", [new_join], items=filt["items"], local=True), True
        if jt == "INNER" and _child_is_tainted_filter(n, 1):   # right input: only for INNER
            filt = n["children"][1]
            new_join = _mk(n["op"], [n["children"][0], filt["children"][0]] + n["children"][2:],
                           keys=n.get("keys"), local=n.get("local_taint", False))
            return _mk("FILTER", [new_join], items=filt["items"], local=True), True
    return n, False


def rule6_pullup_both_side(n):
    # tainted FILTER on either input of a CROSS_PRODUCT -> lift (no guard needed)
    if n["op"] == "CROSS_PRODUCT":
        for idx in (0, 1):
            if _child_is_tainted_filter(n, idx):
                filt = n["children"][idx]
                kids = list(n["children"])
                kids[idx] = filt["children"][0]
                cp = _mk("CROSS_PRODUCT", kids, keys=n.get("keys"), local=n.get("local_taint", False))
                return _mk("FILTER", [cp], items=filt["items"], local=True), True
    return n, False


def rule7_pullup_set_operation(n):
    # tainted FILTER on set-op inputs -> lift only if identical on BOTH branches
    if n["op"] in _SETOP and len(n["children"]) == 2:
        l, r = n["children"]
        if (l["op"] == "FILTER" and r["op"] == "FILTER"
                and l.get("local_taint") and r.get("local_taint")
                and l.get("items") == r.get("items")):
            setop = _mk(n["op"], [l["children"][0], r["children"][0]],
                        keys=n.get("keys"), local=n.get("local_taint", False))
            return _mk("FILTER", [setop], items=l["items"], local=True), True
    return n, False


def rule8_inner_join_to_filter(n):
    # tainted INNER-join Condition -> FILTER[cond] over CROSS_PRODUCT (INNER only)
    if n["op"] in _JOIN:
        keys = n.get("keys", {})
        jt = (keys.get("Join Type", {}) or {}).get("fixed", "INNER")
        cond = keys.get("Conditions", {})
        if jt == "INNER" and cond.get("tainted") and len(n["children"]) == 2:
            cp = _mk("CROSS_PRODUCT", n["children"], local=False)
            item = {"text": None, "tainted": True, "holes": cond.get("holes", []), "members": []}
            return _mk("FILTER", [cp], items=[item], local=True), True
    return n, False


# Rule 8 (inner_join_to_filter) is intentionally OMITTED from the active set: it rewrites a JOIN
# whose CONDITION varies into FILTER[cond] over CROSS_PRODUCT, so the invariant prefix becomes a
# bare cross product. DuckDB's physical planner maps an empty-condition join to PhysicalCrossProduct
# (plan_comparison_join.cpp:34), i.e. it turns a would-be hash join into a MATERIALIZED cartesian
# product -- and since the join condition varies, the join can't be shared anyway. rule8_inner_join_to_filter
# is kept defined (below) but excluded here. Rules 1-7 never touch a join's conditions (a pulled
# single-table filter is pushed back down, never merged into op.conditions), so they can't change the
# chosen join operator. Re-add rule8 only behind a cost gate (|A|x|B| provably tiny).
_RULES = [rule1_filter_split, rule2_projection_split, rule3_pullup_filter, rule4_pullup_projection,
          rule5_pullup_from_left, rule6_pullup_both_side, rule7_pullup_set_operation]


def _apply(node, rule):
    changed = False
    new_kids = []
    for c in node["children"]:
        nc, ch = _apply(c, rule)
        new_kids.append(nc)
        changed = changed or ch
    node["children"] = new_kids
    node, ch = rule(node)
    return node, changed or ch


def pull_up(tree):
    """Apply rules 1-8 to a fixpoint. Returns the restructured tree."""
    changed = True
    while changed:
        changed = False
        for r in _RULES:
            tree, ch = _apply(tree, r)
            changed = changed or ch
    return tree


def prefixes(tree):
    """Maximal invariant (taint==False) subtrees -- the parts to materialize."""
    mark_taint(tree)
    if not tree["taint"]:
        return [tree]
    out = []
    for c in tree["children"]:
        out += prefixes(c)
    return out


# binding noise that differs between inlined COPIES of the same computation: column-binding refs
# (#[table.col]) and the per-node table/cte indices. Normalised away so identical copies match.
_BIND_REF = __import__("re").compile(r"#\[\d+\.\d+\]")
_INDEX_KEYS = {"Table Index", "CTE Index"}


def _norm(v):
    return _BIND_REF.sub("#[]", v) if isinstance(v, str) else json.dumps(v, sort_keys=True)


def _sig(node):
    """Canonical structural+payload signature of a subtree, INVARIANT to table-index renaming, for
    de-duping identical prefixes that arise when a multi-reference CTE is inlined (fresh indices per
    copy). Column-binding refs #[t.c] are normalised and per-node table/cte indices are dropped."""
    if node.get("items") is not None:
        pay = tuple((_norm(it.get("text") or ""), it["tainted"], tuple(it.get("holes", [])),
                     tuple(_norm(c) for c in it.get("cols", []))) for it in node["items"])
    elif node.get("keys"):
        pay = tuple(sorted((k, _norm(v)) for k, v in node["keys"].items() if k not in _INDEX_KEYS))
    else:
        pay = ()
    return (node["op"], pay, tuple(_sig(c) for c in node["children"]))


def distinct_prefixes(pfx):
    """De-dupe a prefix list by signature -> the subtrees to materialize ONCE (references reuse)."""
    seen, out = set(), []
    for p in pfx:
        s = _sig(p)
        if s not in seen:
            seen.add(s)
            out.append(p)
    return out


def pull_up_cluster(plans, assigns, holes):
    """Top level: annotate -> pull up -> extract prefix subtrees."""
    tree = annotate(plans, assigns, holes)
    tree = pull_up(tree)
    return tree, prefixes(tree)


def taint_tree(plans, assigns, holes):
    """Export per-node / per-item taint (+ union column bindings) as a JSON tree, structurally
    parallel to the plan, for the C++ taint-aware pull-up (waddle_materialize_pulled /
    waddle_splice_pulled). ONE per cluster (taint is shared across all members). Node order matches
    the serialized plan (annotate zips read_unopt_plan children in order; the extension walks
    op.children in the same order), so C++ aligns it to the deserialized plan by child index.

    Per node: {op, tainted (this node or any descendant varies), local (this node varies locally),
    items (FILTER/PROJECTION only: per-expression {tainted, cols}, cols = union column bindings the
    item reads across members), children}."""
    tree = annotate(plans, assigns, holes)

    def emit(node):
        mark_taint(node)                                  # per-subtree (mark_taint's `or` short-circuits)
        out = {"op": node["op"], "tainted": node["taint"], "local": node["local_taint"]}
        keep = set()
        if node.get("items") is not None:
            out["items"] = [{"tainted": it["tainted"], "cols": it.get("col_binds", [])}
                            for it in node["items"]]
            for it in node["items"]:
                if it["tainted"]:
                    keep.update(it.get("col_binds", []))
        else:
            keep.update(node.get("tainted_cols", []))     # e.g. AGGREGATE Groups' column bindings
        out["keep"] = sorted(keep)                        # cut columns SOME candidate reads -> force_keep
        out["children"] = [emit(c) for c in node["children"]]
        return out

    return emit(tree)


def invariant_cut_paths(plans, assigns, holes):
    """Dot-separated child-index paths (from the plan root) of the maximal invariant subtrees, as
    EXISTING nodes of the serialized/unoptimized plan. This is exactly the `cut_path` argument that
    the extension's waddle_materialize_plan_json / waddle_splice_plan_json take: read "0.1.0" as
    "from the root, descend into child 0, then child 1, then child 0" -- that node is the top of an
    invariant prefix. "" means the whole plan is invariant (the root itself).

    Computed on the ANNOTATED tree (BEFORE pull_up), so every path addresses a real node of the plan
    that the extension deserializes. The C++ splice replaces one existing node; rule 1/2 splits and
    3-8 moves would tighten the prefix into NEW nodes (needs plan-JSON restructuring) -- deferred.

    The tree node order matches the serialized plan: annotate() builds children via zip over the
    per-member read_unopt_plan children (in order), and the extension walks op.children in the same
    order (PlanToJson / the deserialized tree), so a path here is valid there."""
    tree = annotate(plans, assigns, holes)
    out = []

    def rec(node, path):
        mark_taint(node)                                  # per-subtree (mark_taint's `or` short-circuits)
        if not node["taint"]:
            out.append(path)
            return                                        # maximal: don't descend into an invariant node
        for i, c in enumerate(node["children"]):
            rec(c, f"{path}.{i}" if path else str(i))

    rec(tree, "")
    return out


# ---------------------------------------------------------------------------
# pretty-print
# ---------------------------------------------------------------------------
def show(node, depth=0, prefix_ids=None):
    mark_taint(node)
    lines = []
    tag = "  [PREFIX]" if (prefix_ids is not None and id(node) in prefix_ids) else ""
    lines.append("  " * depth + f"{node['op']}{'' if node['taint'] else '  (invariant)'}{tag}")
    if node.get("items") is not None:
        for it in node["items"]:
            if it["tainted"]:
                lines.append("  " * depth + f"    · {{{','.join(it['holes']) or '?'}}}")
            else:
                lines.append("  " * depth + f"    · {it['text']}"
                             + ("  (passthrough)" if it.get("passthrough") else ""))
    elif node.get("keys"):
        for k, kv in sorted(node["keys"].items()):
            if "fixed" in kv:
                lines.append("  " * depth + f"    {k} = {kv['fixed']}")
            else:
                lines.append("  " * depth + f"    {k} = {{{','.join(kv['holes']) or '?'}}}")
    for c in node["children"]:
        lines += show(c, depth + 1, prefix_ids)
    return lines


if __name__ == "__main__":
    import argparse, os, pathlib
    import cluster_shapes as cs
    ap = argparse.ArgumentParser()
    ap.add_argument("script")
    ap.add_argument("--db")
    args = ap.parse_args()
    cap = cs.capture_loop(args.script)
    db = args.db
    if db is None and cap.get("db_path") and os.path.exists(cap["db_path"]):
        db = cap["db_path"]
    r = cs.analyze(cap["template"], cap["kw"], where=cap.get("where"),
                   distinct=cap.get("distinct", False), db_path=db)
    holes = sorted(cap["kw"])
    print(f"=== {pathlib.Path(args.script).name}: {r['n']} candidates, {r['n_clusters']} clusters ===")
    for i, cl in enumerate(r["clusters"]):
        tree, pfx = pull_up_cluster(cl["plans"], cl["assigns"], holes)
        pids = {id(p) for p in pfx}
        paths = invariant_cut_paths(cl["plans"], cl["assigns"], holes)
        print(f"\n--- cluster {i} (x{cl['count']}) : {len(pfx)} prefix subtree(s) ---")
        print(f"  cut_paths (for waddle_*_plan_json): {paths}")
        for line in show(tree, prefix_ids=pids):
            print("  " + line)
