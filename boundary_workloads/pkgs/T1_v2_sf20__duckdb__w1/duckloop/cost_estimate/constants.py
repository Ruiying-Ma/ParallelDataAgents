"""Calibrated per-tuple / per-byte constants for the roofline cost model.

Values are expressed in ``c_mem`` units (c_mem = 1), taken from the
cross-worker calibration table in ``duckloop_plan_model_simple.md`` section 3.
The estimator only ever uses the *ratio* Ef/Es, so the absolute unit cancels;
keeping c_mem = 1 makes every other constant a pure multiple of a memory touch.

``c_io`` is per **byte** (a spilled byte, write+read round trip). One 32-byte
tuple spilled therefore costs ~1158 c_mem-units, i.e. spilling dominates the
moment it happens. ``c_ie`` is per candidate **pair** (the IE_JOIN word-parallel
bitmap scan, ~c_merge/64) -- a different unit again, used only for IE_JOIN.
"""
from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class Constants:
    # per-tuple (c_mem units) -- v2 calibration, all 6 workers (model doc section 3)
    c_scan: float = 5.33
    c_mem: float = 1.0
    c_copy: float = 113.76
    c_hash: float = 43.13
    c_lookup: float = 117.81
    c_gather: float = 113.76
    c_update: float = 2.56
    c_finalize: float = 113.76
    c_cmp: float = 4.26
    c_move: float = 0.0
    c_part: float = 76.53
    c_merge: float = 4.26
    # per candidate pair (IE_JOIN bitmap scan; ~ c_merge / 64)
    c_ie: float = 0.03
    # per-byte (c_mem units per spilled byte)
    c_io: float = 36.19


DEFAULT_CONSTANTS = Constants()

# Fraction of memory_limit usable as the per-operator budget M (calibrated
# 0.6-0.8; the simple model uses M = c * memory_limit, no per-thread division).
BUDGET_FRACTION = 0.7

# Max survivors to cost with EXPLAIN in a loop estimate (the rest reuse the mean
# scale). Real sweeps trim below this, so it is effectively exhaustive.
MAX_EXPLAIN = 100

# Outer-side block granularity for a nested-loop / blockwise-NL / cross product:
# the inner (RHS) ColumnDataCollection is re-scanned once per outer DataChunk,
# and a DataChunk holds at most one vector = STANDARD_VECTOR_SIZE rows
# (DuckDB vector_size.hpp:16,20). So n_outer_blocks = ceil(card_L / this).
PRODUCT_BLOCK_ROWS = 2048

# Physical hash-table geometry (bytes).
HT_ENTRY = 8            # ht_entry_t / pointer entry
AGG_LOAD_FACTOR = 1.5   # aggregate hash table
JOIN_LOAD_FACTOR = 2.0  # join pointer table
STORED_HASH = 8         # per aggregate-group stored hash
JOIN_ROW_OVERHEAD = 16  # per build row: stored hash (8) + next pointer (8)


def next_pow2(x):
    n = max(int(math.ceil(x)), 1)
    return 1 << (n - 1).bit_length()


def validity_bytes(ncols):
    return (max(int(ncols), 1) + 7) // 8  # ceil(ncols / 8), at least 1
