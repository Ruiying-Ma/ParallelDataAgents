"""Classify each `{placeholder}` in a con.loop template by its clause role.

Method: substitute every ``{name}`` with a unique sentinel identifier, parse the
result with sqlglot, then for each sentinel column node walk up to find (a) which
clause it sits in and (b) whether it is an aggregate argument / equality RHS /
null-guard operand. No rendered-query diffing needed — we own the template, so
the placeholders ARE the varying spans.
"""
from __future__ import annotations

import re

import sqlglot
from sqlglot import exp

from .model import Role, EqPred, AGG_ARG, PROJECT, GROUP_KEY, FROM, OTHER

_PH_RE = re.compile(r"\{([A-Za-z_]\w*)\}")
_SENTINEL = "__ph_{}__"                       # {x} -> __ph_x__ (a valid identifier)


def placeholder_names(template: str) -> list[str]:
    return sorted(set(_PH_RE.findall(template)))


def _clause_container(node: exp.Expression) -> str:
    """Nearest enclosing clause of ``node``: 'where' | 'group' | 'having' |
    'order' | 'from' | 'select'. Determines which slot the placeholder varies."""
    n = node.parent
    while n is not None:
        if isinstance(n, exp.Where):  return "where"
        if isinstance(n, exp.Group):  return "group"
        if isinstance(n, exp.Having): return "having"
        if isinstance(n, exp.Order):  return "order"
        if isinstance(n, (exp.From, exp.Join)): return "from"
        if isinstance(n, exp.Select): return "select"   # stop at owning query scope
        n = n.parent
    return "select"


def _in_agg(node: exp.Expression) -> bool:
    n = node.parent
    while n is not None:
        if isinstance(n, exp.AggFunc):
            return True
        if isinstance(n, exp.Select):   # don't cross into an outer query
            return False
        n = n.parent
    return False


def _eq_partner_col(node: exp.Expression) -> str | None:
    """If ``node`` is one side of an `=` whose other side is a plain column,
    return that column's name (the GROUP BY candidate for R2)."""
    p = node.parent
    if not isinstance(p, exp.EQ):
        return None
    other = p.expression if p.this is node else p.this
    # unwrap a paren/cast around the sentinel side is not needed; just read other
    if isinstance(other, exp.Column):
        return other.sql()
    return None


def _is_null_guard(node: exp.Expression) -> bool:
    """True if ``node`` is the operand of `... IS NOT NULL`."""
    p = node.parent
    return isinstance(p, exp.Not) and isinstance(p.this, exp.Is) or isinstance(p, exp.Is)


def classify(template: str, dialect: str = "duckdb") -> dict[str, Role]:
    """Return {placeholder_name -> Role} for every `{...}` in the template."""
    names = placeholder_names(template)
    sentinel_of = {n: _SENTINEL.format(n) for n in names}
    name_of = {v: k for k, v in sentinel_of.items()}
    probe = _PH_RE.sub(lambda m: sentinel_of[m.group(1)], template)

    tree = sqlglot.parse_one(probe, dialect=dialect)
    roles: dict[str, Role] = {n: Role() for n in names}

    for col in tree.find_all(exp.Column):
        nm = col.name
        if nm not in name_of:
            continue
        r = roles[name_of[nm]]
        clause = _clause_container(col)
        if clause == "select":
            r.tags.add(AGG_ARG if _in_agg(col) else PROJECT)
        elif clause == "group":
            r.tags.add(GROUP_KEY)
        elif clause == "from":
            r.tags.add(FROM)
        elif clause == "where":
            partner = _eq_partner_col(col)
            if partner is not None:
                r.eq = EqPred(partner)
                r.tags.add("EQ")
            elif _is_null_guard(col):
                r.null_guard = True
                r.tags.add("NULL_GUARD")
            else:
                r.tags.add(OTHER)
        else:
            r.tags.add(OTHER)
    return roles
