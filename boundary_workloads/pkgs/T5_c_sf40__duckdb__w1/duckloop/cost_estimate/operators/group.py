"""Hash aggregate / DISTINCT (GROUP): a pipeline sink and a breaker.

Group count follows the simple model's oracle ``card(o)`` (the plan's estimated
output rows). Footprint = one row per group (keys + aggregate state + stored
hash) plus the hash-table pointer array.
"""
from __future__ import annotations

from .. import plan, widths
from ..constants import (AGG_LOAD_FACTOR, HT_ENTRY, STORED_HASH, next_pow2)
from . import base

_DEFAULT_WIDTH = 8


def _key_width(node, ctx):
    if ctx.group_cols:
        return widths.width(ctx.group_cols, ctx.width)
    # DISTINCT or unresolved keys: width of the output columns, else ncols * 8.
    w = widths.width_of_names_in(plan.projections(node), ctx.width)
    return w if w > 0 else plan.ncols(node) * _DEFAULT_WIDTH


# Aggregates that hold no spillable hash table: an ungrouped aggregate keeps a
# single running state, a perfect-hash group-by uses a bounded direct-index array,
# and a reservoir sample keeps a fixed-size reservoir.
_NO_SPILL_GROUP = {"UNGROUPED_AGGREGATE", "PERFECT_HASH_GROUP_BY",
                   "RESERVOIR_SAMPLE"}


def _group_work(node, ctx, role):
    C = ctx.consts
    name = plan.op_name(node)
    n_aggs = len(plan.aggregates(node))
    sum_update = n_aggs * C.c_update
    # UNGROUPED_AGGREGATE has no grouping keys -> no hash table -> drop c_hash.
    hash_c = 0.0 if name == "UNGROUPED_AGGREGATE" else C.c_hash
    work = (plan.card_in(node) * (hash_c + sum_update)
            + plan.card_out(node) * C.c_finalize)
    # PARTITIONED_AGGREGATE repartitions its input across radix partitions.
    if name == "PARTITIONED_AGGREGATE":
        work += plan.card_in(node) * C.c_part
    return work


def _group_footprint(node, ctx):
    if plan.op_name(node) in _NO_SPILL_GROUP:
        return 0
    groups = max(plan.card_out(node), 1)
    key_w = _key_width(node, ctx)
    state = widths.agg_state_total(plan.aggregates(node))
    # exact COUNT(DISTINCT x): extra per-group state sized by the distinct column.
    distinct = 0
    if ctx.dcol and ctx.dcol_ndv:
        rows_per_group = min(ctx.dcol_ndv, max(plan.card_in(node) / groups, 1))
        distinct = rows_per_group * ctx.width.get(ctx.dcol, _DEFAULT_WIDTH)
    per_group = key_w + state + STORED_HASH + distinct
    array = next_pow2(groups * AGG_LOAD_FACTOR) * HT_ENTRY
    return groups * per_group + array


def _group_spill(node, ctx):
    over = _group_footprint(node, ctx) - ctx.budget
    if over <= 0:
        return 0.0, 0.0
    return plan.card_in(node) * ctx.consts.c_part, over


WORK = {base.GROUP: _group_work}
FOOTPRINT = {base.GROUP: _group_footprint}
SPILL = {base.GROUP: _group_spill}
