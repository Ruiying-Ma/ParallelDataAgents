"""Operator taxonomy: physical-name -> cost class, and the role decomposition.

A cost class names how an operator does work (SCAN, GROUP, BUILD, ...). A role
splits a single physical operator into the pipeline stages it drives: a hash
join is one node but contributes BUILD (a pipeline SINK) and PROBE (streaming).
"""
from __future__ import annotations

from .. import plan

# roles
SINK = "SINK"
PROBE = "PROBE"

# cost classes
SCAN = "SCAN"
MEMSCAN = "MEMSCAN"
STREAM = "STREAM"
BUILD = "BUILD"
PROBE_C = "PROBE"
GROUP = "GROUP"
SORT = "SORT"
TOPN = "TOPN"
PRODUCT = "PRODUCT"
MERGE = "MERGE"
MATERIALIZE = "MATERIALIZE"
FREE = "FREE"

_SCAN = {"SEQ_SCAN", "TABLE_SCAN"}
# Memory scans: read an already-materialized collection (CTE/temp table, delim
# chunk, expression list, recursive-cte working set, ...) -> a memory scan, not a
# breaker. Both q-on-sample and q-on-full plans use CTE_SCAN symmetrically.
_MEMSCAN = {"COLUMN_DATA_SCAN", "CHUNK_SCAN", "CTE_SCAN", "DELIM_SCAN",
            "EXPRESSION_SCAN", "RECURSIVE_CTE_SCAN", "RECURSIVE_RECURRING_CTE_SCAN",
            "POSITIONAL_SCAN"}
_STREAM = {"FILTER", "PROJECTION", "UNNEST", "STREAMING_WINDOW",
           "STREAMING_SAMPLE", "UNION"}
_HASH_JOIN = {"HASH_JOIN"}
# Delim joins: modeled as a streaming PROBE (the join itself is not a breaker).
# They ALSO run a hidden distinct hash-aggregate breaker that this model ignores.
_DELIM_JOIN = {"LEFT_DELIM_JOIN", "RIGHT_DELIM_JOIN"}
# Merge/inequality/as-of joins: sort breaker(s). PIECEWISE sorts RHS only; IE_JOIN
# and ASOF_JOIN sort both sides (IE_JOIN adds a word-parallel bitmap join term).
_MERGE = {"PIECEWISE_MERGE_JOIN", "IE_JOIN", "ASOF_JOIN"}
# Nested-loop / cross: materialize the inner (RHS) into a spillable CDC, re-read
# once per outer block. POSITIONAL_JOIN lands here for Bytes but has LINEAR work
# and a single RHS rescan (a positional zip, not a product) -- handled in join.py.
_PRODUCT = {"NESTED_LOOP_JOIN", "BLOCKWISE_NL_JOIN", "CROSS_PRODUCT",
            "POSITIONAL_JOIN"}
# Aggregates. UNGROUPED_AGGREGATE (no keys -> drop c_hash, card=1, no spill),
# PERFECT_HASH_GROUP_BY (direct-index, no spill) and RESERVOIR_SAMPLE (bounded)
# never spill; PARTITIONED_AGGREGATE adds a c_part term -- all handled in group.py.
_GROUP = {"HASH_GROUP_BY", "DISTINCT", "PARTITIONED_AGGREGATE",
          "PERFECT_HASH_GROUP_BY", "UNGROUPED_AGGREGATE", "RESERVOIR_SAMPLE",
          "PIVOT"}
_SORT = {"ORDER_BY", "WINDOW"}
_TOPN = {"TOP_N"}
# Materialize sinks (buffer rows into a ColumnDataCollection). CREATE_TABLE_AS is
# kept here (not treated as unmodeled write DDL) because it is the model's own
# Phase-1 loop-materialization vehicle; LIMIT_PERCENT buffers ALL input.
_MATERIALIZE = {"CTE", "RECURSIVE_CTE", "RECURSIVE_KEY_CTE", "RESULT_COLLECTOR",
                "LIMIT_PERCENT", "CREATE_TABLE_AS", "BATCH_CREATE_TABLE_AS",
                "COLUMN_DATA_MATERIALIZE"}
# Explicit no-op sinks (everything unmatched also falls through to FREE).
_FREE = {"LIMIT", "STREAMING_LIMIT"}

# spill tag reported to callers (keeps the {'agg','join','sort'} vocabulary)
SPILL_TAG = {GROUP: "agg", BUILD: "join", PRODUCT: "join",
             MERGE: "join", SORT: "sort", MATERIALIZE: "materialize"}


def cost_class(node, role):
    """Cost class of ``node`` when acting in ``role``."""
    name = plan.op_name(node)
    if name in _SCAN:
        return SCAN
    if name in _MEMSCAN:
        return MEMSCAN
    if name in _STREAM:
        return STREAM
    if name in _HASH_JOIN:
        return BUILD if role == SINK else PROBE_C
    if name in _DELIM_JOIN:
        return PROBE_C          # streaming probe; the hidden distinct HT is ignored
    if name in _MERGE:
        return MERGE
    if name in _PRODUCT:
        return PRODUCT
    if name in _GROUP:
        return GROUP
    if name in _SORT:
        return SORT
    if name in _TOPN:
        return TOPN
    if name in _MATERIALIZE:
        return MATERIALIZE
    return FREE


def roles_of(node):
    """Roles a node contributes. A hash join drives two pipelines (BUILD sink +
    PROBE); every other operator contributes a single SINK role."""
    if plan.op_name(node) in _HASH_JOIN:
        return (SINK, PROBE)
    return (SINK,)
