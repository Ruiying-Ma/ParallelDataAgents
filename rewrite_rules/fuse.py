"""Flat fusion engine: R1 (aggregate-projection fusion) + R2 (equality
predicate -> GROUP BY), with the null-guard drop and count(*) guard.

Scope: a single-block SELECT (no nested subquery in FROM) whose varying
placeholders are each either
  * an aggregate argument (optionally also a `{ph} IS NOT NULL` guard), or
  * the RHS of an equality `col = {ph}`  (-> GROUP BY col).
Anything else -> ``fuse`` returns None and the caller keeps the per-query path.

Returns a ``FusedPlan``: the one fused SQL plus ``unpivot(df)`` that melts the
wide result back into one row per original loop combo.
"""
from __future__ import annotations

from dataclasses import dataclass
from itertools import product
from typing import Callable

import sqlglot
from sqlglot import exp

from .roles import classify, placeholder_names, _SENTINEL
from .model import AGG_ARG


@dataclass
class FusedPlan:
    sql: str
    unpivot: Callable          # (pandas.DataFrame) -> tidy pandas.DataFrame


def _combos(names, where, distinct, grid):
    keys = [n for n in names if n in grid]
    out = []
    seen = set()
    for tup in product(*[grid[k] for k in keys]):
        vals = dict(zip(keys, tup))
        if where is not None and not where(**vals):
            continue
        if distinct:
            fp = tuple(sorted(map(repr, vals.values())))
            if fp in seen:
                continue
            seen.add(fp)
        out.append(vals)
    return keys, out


def _sub_sentinels(node, mapping):
    """In a copied subtree, replace sentinel columns by real column exprs."""
    for col in list(node.find_all(exp.Column)):
        if col.name in mapping:
            col.replace(sqlglot.parse_one(mapping[col.name], dialect="duckdb"))
    return node


def fuse(template: str, *, where=None, distinct=False, dialect="duckdb", **grid) -> FusedPlan | None:
    names = placeholder_names(template)
    roles = classify(template, dialect)

    agg_names = [n for n in names if roles[n].only(AGG_ARG, "NULL_GUARD")]
    eq_names  = [n for n in names if roles[n].eq is not None and roles[n].tags == {"EQ"}]
    if set(agg_names) | set(eq_names) != set(names):
        return None                                   # some placeholder unhandled -> bail

    sentinel = {n: _SENTINEL.format(n) for n in names}
    import re
    probe = re.sub(r"\{([A-Za-z_]\w*)\}", lambda m: sentinel[m.group(1)], template)
    tree = sqlglot.parse_one(probe, dialect=dialect)
    if not isinstance(tree, exp.Select) or tree.args.get("with"):
        return None
    if any(isinstance(f, exp.Subquery) for f in tree.find_all(exp.Subquery)):
        return None                                   # nested -> flat engine can't handle

    group_cols = [roles[n].eq.col for n in eq_names]
    orig_items = tree.expressions                     # template SELECT items (with sentinels)

    # ── rebuild WHERE: drop eq-predicate + null-guard conjuncts, keep the rest ──
    kept = []
    where_node = tree.args.get("where")
    if where_node:
        for cond in where_node.this.flatten() if isinstance(where_node.this, exp.And) else [where_node.this]:
            cols = {c.name for c in cond.find_all(exp.Column)}
            drop = (isinstance(cond, exp.EQ) and cols & set(sentinel[n] for n in eq_names)) or \
                   (isinstance(cond, (exp.Is,)) and cols & set(sentinel[n] for n in agg_names)) or \
                   (isinstance(cond, exp.Not) and cols & set(sentinel[n] for n in agg_names))
            if not drop:
                kept.append(cond)

    keys, combos = _combos(names, where, distinct, grid)

    # ── dedup the aggregate part over the GROUP BY key ──────────────────────
    # combos that share the same agg-arg values but differ only in an eq value
    # need the aggregate computed ONCE (each group emits it), not once per combo.
    def agg_key(vals):
        return tuple(vals[n] for n in agg_names)

    distinct_aggs = list(dict.fromkeys(agg_key(v) for v in combos))
    alias_by_aggkey = {}                               # agg_key -> {metric_base: alias}

    # ── build fused SELECT list: group cols + one aliased item set per agg-key ─
    new_items = [exp.column(gc) for gc in group_cols]
    for i, ak in enumerate(distinct_aggs):
        colmap = {sentinel[n]: v for n, v in zip(agg_names, ak)}
        aliases = {}
        for item in orig_items:
            base_alias = item.alias_or_name
            new_alias = f"{base_alias}__{i}"
            expr = item.unalias().copy()
            # count(*) + null-guarded agg args  ->  regr_count(y, x)  (pairwise n)
            if isinstance(expr, exp.Count) and isinstance(expr.this, exp.Star) \
               and all(roles[n].null_guard for n in agg_names) and len(agg_names) == 2:
                x, y = ak
                expr = sqlglot.parse_one(f"regr_count({y}, {x})", dialect=dialect)
            else:
                _sub_sentinels(expr, colmap)
            new_items.append(exp.alias_(expr, new_alias))
            aliases[base_alias] = new_alias
        alias_by_aggkey[ak] = aliases

    plan_rows = [(vals, alias_by_aggkey[agg_key(vals)]) for vals in combos]
    tree.set("expressions", new_items)

    # ── WHERE = kept invariant conjuncts AND (group col IN requested values) ──
    conds = list(kept)
    for n in eq_names:
        vals = sorted({repr(v.get(n)) for v in combos if n in v})
        in_list = ", ".join(sorted({_lit(cv[n]) for cv in combos}))
        conds.append(sqlglot.parse_one(f"{roles[n].eq.col} IN ({in_list})", dialect=dialect))
    tree.set("where", None)
    if conds:
        tree = tree.where(*[c.sql(dialect=dialect) for c in conds])

    # ── GROUP BY the promoted columns ──
    if group_cols:
        tree = tree.group_by(*group_cols)

    fused_sql = tree.sql(dialect=dialect, pretty=True)

    def unpivot(df):
        import pandas as pd
        rows = []
        metric_bases = [it.alias_or_name for it in orig_items]
        for vals, aliases in plan_rows:
            if group_cols:
                key = {roles[n].eq.col: vals[n] for n in eq_names}
                sub = df
                for col, v in key.items():
                    sub = sub[sub[col] == v]
                if sub.empty:
                    continue
                r = sub.iloc[0]
            else:
                r = df.iloc[0]
            row = dict(vals)
            for base in metric_bases:
                row[base] = r[aliases[base]]
            rows.append(row)
        return pd.DataFrame(rows)

    return FusedPlan(sql=fused_sql, unpivot=unpivot)


def _lit(v):
    return f"'{v}'" if isinstance(v, str) else str(v)
