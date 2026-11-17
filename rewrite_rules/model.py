"""Shared data model for the rewrite-rule engine.

A *rule* keys off WHERE a loop placeholder lands in the query (its clause role).
We classify each ``{placeholder}`` once, then rules dispatch on the role set.
"""
from __future__ import annotations

from dataclasses import dataclass, field


# ── placeholder roles ────────────────────────────────────────────────────────
# Each names one clause context a `{placeholder}` can occupy. A placeholder may
# occupy several at once (e.g. the candidate col is an AGG_ARG *and* a FILTER
# operand *and* a GROUP_KEY), so classify() returns a *set* of these per name.
AGG_ARG    = "AGG_ARG"     # argument of an aggregate func in the SELECT list
PROJECT    = "PROJECT"     # a bare (non-aggregate) SELECT expression
GROUP_KEY  = "GROUP_KEY"   # appears in GROUP BY
FROM       = "FROM"        # in FROM / JOIN (structural — blocks fusion)
OTHER      = "OTHER"       # anywhere else we don't handle


@dataclass(frozen=True)
class EqPred:
    """The placeholder is the RHS of an equality `col = {ph}` in WHERE.
    ``col`` is the left-hand column; this is the R2 (predicate->GROUP BY) hook."""
    col: str


@dataclass(frozen=True)
class NullGuard:
    """The placeholder is the operand of `{ph} IS NOT NULL` in WHERE.
    Droppable when {ph} is also an AGG_ARG (null-skipping aggregates)."""
    pass


@dataclass
class Role:
    """All clause contexts one placeholder occupies, plus captured details."""
    tags: set = field(default_factory=set)      # subset of the string roles above
    eq: EqPred | None = None                     # set if it's an equality RHS
    null_guard: bool = False                     # set if `{ph} IS NOT NULL` seen

    def only(self, *tags) -> bool:
        return self.tags and self.tags <= set(tags)
