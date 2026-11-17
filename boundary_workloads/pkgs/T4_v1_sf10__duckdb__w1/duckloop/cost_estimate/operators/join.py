"""Joins: hash join (BUILD sink + PROBE), PRODUCT (nested-loop/cross), MERGE.

BUILD is the only breaker with a spillable footprint (the build-side hash table).
PROBE is streaming. PRODUCT and MERGE carry light spill models.
"""
from __future__ import annotations

import math

from .. import plan, widths
from ..constants import (JOIN_LOAD_FACTOR, JOIN_ROW_OVERHEAD, HT_ENTRY,
                         PRODUCT_BLOCK_ROWS, next_pow2, validity_bytes)
from . import base


def _lr_children(node):
    """(left, right) child dicts. children[0]=LEFT/outer, children[-1]=RIGHT/inner
    (DuckDB plan_comparison_join.cpp:27-28). The RIGHT child is the side a
    nested-loop / blockwise-NL / cross product materializes into a spillable
    ColumnDataCollection; the LEFT streams and re-scans it."""
    ch = [c for c in (node.get("children") or []) if isinstance(c, dict)]
    if len(ch) < 2:
        return None, None
    return ch[0], ch[-1]


def _side_bytes(child, ctx):
    if child is None:
        return 0
    w = max(widths.width_of_names_in(plan.projections(child), ctx.width),
            JOIN_ROW_OVERHEAD)
    return plan.card_out(child) * w


# ── build side (pipeline sink) ───────────────────────────────────────────────

def _build_work(node, ctx, role):
    C = ctx.consts
    build, _ = plan.card_lr(node)
    return build * (C.c_hash + C.c_copy)


def _build_cols_width(node, ctx):
    """Build-side payload width. Best-effort: base columns named in the join
    Conditions plus the smaller child's projections; floored so it never drops
    below the old flat per-row estimate."""
    cond = plan.condition_text(node)
    w = widths.width_of_names_in(cond, ctx.width)
    ch = node.get("children") or []
    if ch:
        build_child = min((c for c in ch if isinstance(c, dict)),
                          key=lambda c: plan.card_out(c), default=None)
        if build_child is not None:
            w += widths.width_of_names_in(plan.projections(build_child), ctx.width)
    return w


def _build_footprint(node, ctx):
    build, _ = plan.card_lr(node)
    if build <= 0:
        return 0
    per_row = _build_cols_width(node, ctx) + JOIN_ROW_OVERHEAD
    per_row = max(per_row, JOIN_ROW_OVERHEAD)
    pointer_table = next_pow2(build * JOIN_LOAD_FACTOR) * HT_ENTRY
    return build * per_row + pointer_table


def _build_spill(node, ctx):
    over = _build_footprint(node, ctx) - ctx.budget
    if over <= 0:
        return 0.0, 0.0
    build, probe = plan.card_lr(node)
    probe_bytes = probe * max(_build_cols_width(node, ctx), JOIN_ROW_OVERHEAD)
    extra_cpu = (build + probe) * ctx.consts.c_part
    return extra_cpu, over + probe_bytes


# ── hash-join probe (streaming) ──────────────────────────────────────────────

def _probe_work(node, ctx, role):
    C = ctx.consts
    _, probe = plan.card_lr(node)
    return probe * (C.c_hash + C.c_lookup) + plan.card_out(node) * C.c_gather


# ── nested-loop / cross product ──────────────────────────────────────────────

def _product_work(node, ctx, role):
    C = ctx.consts
    # POSITIONAL_JOIN is a positional zip, NOT a product: linear work, RHS scanned
    # once in lockstep -> max(card_L, card_R) * ncols * c_copy.
    if plan.op_name(node) == "POSITIONAL_JOIN":
        left, right = _lr_children(node)
        cl = plan.card_out(left) if left is not None else 0
        cr = plan.card_out(right) if right is not None else 0
        return max(cl, cr) * plan.ncols(node) * C.c_copy
    build, probe = plan.card_lr(node)
    return build * probe * plan.expr_cost(plan.condition_text(node), C)


def _product_footprint(node, ctx):
    """Bytes(PRODUCT) = card_R * width(rhscols): the inner (right) side buffered in
    the ColumnDataCollection (POSITIONAL_JOIN materializes its RHS the same way)."""
    _, right = _lr_children(node)
    return _side_bytes(right, ctx)


def _product_spill(node, ctx):
    inner = _product_footprint(node, ctx)               # Bytes(o)
    if inner <= ctx.budget:                             # Spilled(o) == 0
        return 0.0, 0.0
    # POSITIONAL_JOIN scans the RHS ONCE in lockstep -> a single rescan.
    if plan.op_name(node) == "POSITIONAL_JOIN":
        return 0.0, inner
    # NL / blockwise / cross: inner re-read once per outer DataChunk (<=2048 rows).
    left, _ = _lr_children(node)
    outer = plan.card_out(left) if left is not None else 0
    n_outer_blocks = max(1, math.ceil(outer / PRODUCT_BLOCK_ROWS))
    return 0.0, n_outer_blocks * inner


# ── piecewise merge join ─────────────────────────────────────────────────────

def _merge_work(node, ctx, role):
    C = ctx.consts
    build, probe = plan.card_lr(node)
    out = plan.card_out(node)

    def sort_cost(n):
        return n * max(math.log2(max(n, 2)), 1.0) * C.c_cmp
    work = sort_cost(build) + sort_cost(probe) + (build + probe + out) * C.c_merge
    # IE_JOIN (2 inequalities) is WORSE than linear: its join phase does a
    # word-parallel bitmap scan ~ card_L*card_R/64 -> add card_L*card_R*c_ie.
    if plan.op_name(node) == "IE_JOIN":
        work += build * probe * C.c_ie
    return work


def _merge_footprint(node, ctx):
    """IE_JOIN / ASOF_JOIN materialize+sort BOTH sides -> card_L*w(lhs)+card_R*w(rhs);
    a PIECEWISE_MERGE_JOIN globally sorts only the RHS -> drop the card_L term (its
    LHS is sorted transiently per chunk). Confirmed against DuckDB source
    (physical_iejoin.cpp:78-88, physical_piecewise_merge_join.cpp:113-115)."""
    left, right = _lr_children(node)
    rhs = _side_bytes(right, ctx)
    if plan.op_name(node) in ("IE_JOIN", "ASOF_JOIN"):
        return _side_bytes(left, ctx) + rhs
    return rhs


def _merge_spill(node, ctx):
    b = _merge_footprint(node, ctx)
    if b <= ctx.budget:
        return 0.0, 0.0
    return 0.0, b  # both sorted runs spill


WORK = {
    base.BUILD: _build_work,
    base.PROBE_C: _probe_work,
    base.PRODUCT: _product_work,
    base.MERGE: _merge_work,
}
FOOTPRINT = {
    base.BUILD: _build_footprint,
    base.PRODUCT: _product_footprint,
    base.MERGE: _merge_footprint,
}
SPILL = {
    base.BUILD: _build_spill,
    base.PRODUCT: _product_spill,
    base.MERGE: _merge_spill,
}
