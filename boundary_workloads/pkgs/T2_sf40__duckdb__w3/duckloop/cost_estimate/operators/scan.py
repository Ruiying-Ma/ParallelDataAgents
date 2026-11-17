"""Streaming sources and pass-through operators: SCAN, MEMSCAN, STREAM.

None of these are pipeline breakers, so they hold no spillable footprint and
their spill cost is always zero. They contribute CPU work only.
"""
from __future__ import annotations

from .. import plan
from . import base


def _scan_work(node, ctx, role):
    C = ctx.consts
    table = plan.table_name(node)
    raw = ctx.table_rows(table) if table else 0
    if not raw:
        raw = plan.card_in(node) or plan.card_out(node)
    filters = plan.extra(node).get("Filters") or plan.condition_text(node)
    return raw * plan.ncols(node) * C.c_scan + raw * plan.expr_cost(filters, C)


def _memscan_work(node, ctx, role):
    C = ctx.consts
    return plan.card_out(node) * plan.ncols(node) * C.c_mem


def _stream_work(node, ctx, role):
    C = ctx.consts
    tuple_cost = plan.expr_cost(
        plan.projections(node) or plan.condition_text(node), C)
    return plan.card_in(node) * tuple_cost


WORK = {
    base.SCAN: _scan_work,
    base.MEMSCAN: _memscan_work,
    base.STREAM: _stream_work,
}
FOOTPRINT = {}
SPILL = {}
