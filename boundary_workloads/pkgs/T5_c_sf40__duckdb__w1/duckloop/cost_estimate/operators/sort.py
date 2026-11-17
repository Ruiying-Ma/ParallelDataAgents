"""SORT (order-by / window) and TOP_N.

SORT is a breaker: it materializes all input rows into runs, so on spill it
writes the entire footprint (not just the overflow). TOP_N keeps only N rows,
so it is treated as streaming with no spillable footprint.
"""
from __future__ import annotations

import math

from .. import plan, widths
from . import base

_DEFAULT_WIDTH = 8


def _sort_work(node, ctx, role):
    C = ctx.consts
    n = plan.card_in(node)
    keys_cost = plan.expr_cost(plan.order_text(node), C)
    return n * max(math.log2(max(n, 2)), 1.0) * C.c_cmp * keys_cost + n * C.c_move


def _sort_row_width(node, ctx):
    key_w = widths.width_of_names_in(plan.order_text(node), ctx.width)
    # payload = the columns flowing through the sort (its child's output).
    payload_w = 0
    for c in (node.get("children") or []):
        if isinstance(c, dict):
            payload_w += widths.width_of_names_in(plan.projections(c), ctx.width)
    per_row = key_w + payload_w
    return per_row if per_row > 0 else plan.ncols(node) * _DEFAULT_WIDTH


def _sort_footprint(node, ctx):
    return plan.card_in(node) * _sort_row_width(node, ctx)


def _sort_spill(node, ctx):
    b = _sort_footprint(node, ctx)
    if b <= ctx.budget:
        return 0.0, 0.0
    return 0.0, b  # external sort spills ALL runs


def _topn_work(node, ctx, role):
    C = ctx.consts
    n = plan.card_in(node)
    keep = plan.limit_n(node)
    return n * max(math.log2(max(keep, 2)), 1.0) * C.c_cmp


WORK = {base.SORT: _sort_work, base.TOPN: _topn_work}
FOOTPRINT = {base.SORT: _sort_footprint}
SPILL = {base.SORT: _sort_spill}
