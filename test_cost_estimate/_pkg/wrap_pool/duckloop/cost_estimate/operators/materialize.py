"""MATERIALIZE (CTE / ColumnDataCollection): columnar, no hash table.

Footprint = output rows times the summed width of the output columns; on spill
it writes the overflow beyond the budget.
"""
from __future__ import annotations

from .. import plan, widths
from . import base

_DEFAULT_WIDTH = 8


def _mat_work(node, ctx, role):
    return plan.card_in(node) * plan.ncols(node) * ctx.consts.c_copy


def _mat_row_width(node, ctx):
    w = widths.width_of_names_in(plan.projections(node), ctx.width)
    return w if w > 0 else plan.ncols(node) * _DEFAULT_WIDTH


def _mat_footprint(node, ctx):
    return plan.card_out(node) * _mat_row_width(node, ctx)


def _mat_spill(node, ctx):
    over = _mat_footprint(node, ctx) - ctx.budget
    if over <= 0:
        return 0.0, 0.0
    return 0.0, over


WORK = {base.MATERIALIZE: _mat_work}
FOOTPRINT = {base.MATERIALIZE: _mat_footprint}
SPILL = {base.MATERIALIZE: _mat_spill}
