"""Planner-side disk-spill prediction for a PostgreSQL 16 plan (plain EXPLAIN).

PostgreSQL's planner decides PER OPERATOR whether that operator's working set
exceeds its memory limit, and only folds the answer into the cost -- plain
``EXPLAIN`` never prints it (except for hash aggregates). Here each such test is
re-implemented in Python EXACTLY as in the 16.x sources, on the numbers plain
``EXPLAIN (FORMAT JSON)`` reports (``Plan Rows`` / ``Plan Width``) plus the
session's ``work_mem`` / ``hash_mem_multiplier``. A plan spills iff ANY of its
operators spills.

Operators with a spill test in the planner:

* Sort            -- ``cost_tuplesort`` (costsize.c)
* Hash (join)     -- ``ExecChooseHashTableSize`` (nodeHash.c), via
                     ``initial_cost_hashjoin``
* Materialize     -- ``cost_material`` (costsize.c)
* Hash aggregate  -- ``cost_agg`` / ``hash_agg_set_limits``: NOT re-implemented,
                     because EXPLAIN reports the planner's own verdict as
                     ``Planned Partitions`` (> 0 iff it expects to spill).

Operators the planner has NO spill test for (WindowAgg, CTE / function scans,
sorts inside an aggregate, Incremental Sort's per-group sorts whose group count
EXPLAIN does not show) are ignored.

Constants are those of a 64-bit build (MAXALIGN = 8).
"""
from __future__ import annotations

import math

_MAXALIGN = 8
_HEAP_TUPLE_HEADER = 24          # MAXALIGN(SizeofHeapTupleHeader = 23)
_MINIMAL_TUPLE_HEADER = 16       # MAXALIGN(SizeofMinimalTupleHeader = 15)
_HJTUPLE_OVERHEAD = 16           # MAXALIGN(sizeof(HashJoinTupleData))
_HASHJOINTUPLE_PTR = 8           # sizeof(HashJoinTuple)
_SKEW_BUCKET_OVERHEAD = 16       # MAXALIGN(sizeof(HashSkewBucket))
_SKEW_HASH_MEM_PERCENT = 2
_NTUP_PER_BUCKET = 1
_MAX_ALLOC_SIZE = 0x3fffffff
_INT_MAX = 2147483647
_SIZE_MAX = 2 ** 64 - 1
_BLCKSZ = 8192


def _maxalign(x):
    return (int(x) + _MAXALIGN - 1) & ~(_MAXALIGN - 1)


def _relation_byte_size(tuples, width):
    """costsize.c ``relation_byte_size``."""
    return tuples * (_maxalign(width) + _HEAP_TUPLE_HEADER)


def _nextpow2_32(n):
    n = int(n)
    return 1 if n <= 1 else 1 << (n - 1).bit_length()


def _prevpow2(n):
    n = int(n)
    return 0 if n <= 0 else 1 << (n.bit_length() - 1)


def _hash_mem_bytes(work_mem_kb, hash_mem_multiplier):
    """nodeHash.c ``get_hash_memory_limit``."""
    return int(min(float(work_mem_kb) * hash_mem_multiplier * 1024.0, float(_SIZE_MAX)))


def _parallel_divisor(workers, leader_participation=True):
    """costsize.c ``get_parallel_divisor``."""
    d = float(workers)
    if leader_participation:
        lc = 1.0 - 0.3 * workers
        if lc > 0:
            d += lc
    return d


# ── per-operator tests ───────────────────────────────────────────────────────
def sort_spills(tuples, width, work_mem_kb, limit_tuples=-1.0):
    """``cost_tuplesort``: a disk-based sort iff the bytes to keep exceed
    ``work_mem`` (a LIMIT-bounded sort keeps only the first ``limit_tuples``)."""
    if tuples < 2.0:
        tuples = 2.0
    input_bytes = _relation_byte_size(tuples, width)
    if 0 < limit_tuples < tuples:
        output_bytes = _relation_byte_size(limit_tuples, width)
    else:
        output_bytes = input_bytes
    return output_bytes > work_mem_kb * 1024


def material_spills(tuples, width, work_mem_kb):
    """``cost_material``: spills iff the materialized bytes exceed ``work_mem``."""
    return _relation_byte_size(tuples, width) > work_mem_kb * 1024


def hash_numbatches(ntuples, tupwidth, work_mem_kb, hash_mem_multiplier,
                    try_combined_hash_mem=False, parallel_workers=0,
                    useskew=True):
    """nodeHash.c ``ExecChooseHashTableSize`` -> ``numbatches`` (> 1 = spill)."""
    if ntuples <= 0.0:
        ntuples = 1000.0
    tupsize = (_HJTUPLE_OVERHEAD + _MINIMAL_TUPLE_HEADER + _maxalign(tupwidth))
    inner_rel_bytes = ntuples * tupsize
    hash_table_bytes = _hash_mem_bytes(work_mem_kb, hash_mem_multiplier)
    if try_combined_hash_mem:
        newlimit = float(hash_table_bytes) * float(parallel_workers + 1)
        hash_table_bytes = int(min(newlimit, float(_SIZE_MAX)))
    if useskew:
        bytes_per_mcv = tupsize + 8 * _HASHJOINTUPLE_PTR + 4 + _SKEW_BUCKET_OVERHEAD
        skew_mcvs = hash_table_bytes // bytes_per_mcv
        skew_mcvs = (skew_mcvs * _SKEW_HASH_MEM_PERCENT) // 100
        skew_mcvs = min(skew_mcvs, _INT_MAX)
        if skew_mcvs > 0:
            hash_table_bytes -= skew_mcvs * bytes_per_mcv
    max_pointers = hash_table_bytes // _HASHJOINTUPLE_PTR
    max_pointers = min(max_pointers, _MAX_ALLOC_SIZE // _HASHJOINTUPLE_PTR)
    max_pointers = _prevpow2(max_pointers)
    max_pointers = min(max_pointers, _INT_MAX // 2 + 1)
    dbuckets = math.ceil(ntuples / _NTUP_PER_BUCKET)
    dbuckets = min(dbuckets, max_pointers)
    nbuckets = max(int(dbuckets), 1024)
    nbuckets = _nextpow2_32(nbuckets)
    bucket_bytes = _HASHJOINTUPLE_PTR * nbuckets
    if inner_rel_bytes + bucket_bytes > hash_table_bytes:
        if try_combined_hash_mem:
            return hash_numbatches(ntuples, tupwidth, work_mem_kb,
                                   hash_mem_multiplier, False, parallel_workers,
                                   useskew)
        bucket_size = tupsize * _NTUP_PER_BUCKET + _HASHJOINTUPLE_PTR
        if hash_table_bytes <= bucket_size:
            sbuckets = 1
        else:
            sbuckets = _nextpow2_32(hash_table_bytes // bucket_size)
        sbuckets = min(sbuckets, max_pointers)
        nbuckets = _nextpow2_32(int(sbuckets))
        bucket_bytes = nbuckets * _HASHJOINTUPLE_PTR
        dbatch = math.ceil(inner_rel_bytes / (hash_table_bytes - bucket_bytes))
        dbatch = min(dbatch, max_pointers)
        return _nextpow2_32(max(2, int(dbatch)))
    return 1


# ── plan walk ────────────────────────────────────────────────────────────────
def _children(node):
    return node.get("Plans") or []


def _input(node):
    """The node's data input: its ``Outer`` child -- NOT an InitPlan / SubPlan
    child, which EXPLAIN may list first."""
    kids = [k for k in _children(node)
            if k.get("Parent Relationship") not in ("InitPlan", "SubPlan")]
    outer = [k for k in kids if k.get("Parent Relationship") == "Outer"]
    return (outer or kids or [None])[0]



# ── parallel worker counts (allpaths.c / pathnode.c) ─────────────────────────
class Ctx:
    """Session settings + a relation-size oracle for the parallel rules.
    ``rel_info(relname) -> (heap_pages, rel_parallel_workers or -1)`` (``None``
    if unknown)."""

    def __init__(self, work_mem_kb, hash_mem_multiplier, *, leader_participation=True,
                 max_workers_per_gather=2, min_parallel_table_scan_size=1024,
                 enable_parallel_append=True, rel_info=None):
        self.wm = work_mem_kb
        self.hm = hash_mem_multiplier
        self.leader = leader_participation
        self.max_pg = max_workers_per_gather
        self.min_scan = min_parallel_table_scan_size
        self.par_append = enable_parallel_append
        self.rel_info = rel_info


def compute_parallel_worker(heap_pages, rel_parallel_workers, ctx):
    """allpaths.c ``compute_parallel_worker`` for a base-relation heap scan."""
    if rel_parallel_workers is not None and rel_parallel_workers != -1:
        w = rel_parallel_workers
    else:
        if heap_pages < ctx.min_scan:
            return 0
        threshold = max(ctx.min_scan, 1)
        w = 1
        while heap_pages >= threshold * 3:
            w += 1
            threshold *= 3
            if threshold > _INT_MAX // 3:
                break
    return min(w, ctx.max_pg)


_JOINS = ("Hash Join", "Nested Loop", "Merge Join")


def partial_workers(node, ctx):
    """``parallel_workers`` of the (partial) path that produced ``node``, or
    ``None`` when it cannot be derived from the plan (parallel index / bitmap
    scans). Scans: from the relation size; joins: the outer path's; Append: the
    max over its children raised to ``floor(log2(n)) + 1`` (parallel append),
    capped at ``max_parallel_workers_per_gather``; other nodes: their child's."""
    nt = node.get("Node Type")
    kids = _children(node)
    if nt in ("Seq Scan", "Sample Scan"):
        if not node.get("Parallel Aware"):
            return 0
        info = ctx.rel_info(node.get("Relation Name")) if ctx.rel_info else None
        if info is None:
            return None
        return compute_parallel_worker(info[0], info[1], ctx)
    if nt in ("Index Scan", "Index Only Scan", "Bitmap Heap Scan"):
        return None if node.get("Parallel Aware") else 0
    if nt in ("Append", "Merge Append"):
        kids = [k for k in kids
                if k.get("Parent Relationship") not in ("InitPlan", "SubPlan")]
        ws = [partial_workers(k, ctx) for k in kids]
        if any(w is None for w in ws):
            return None
        w = max(ws) if ws else 0
        if ctx.par_append and kids:
            w = max(w, (len(kids).bit_length() - 1) + 1)
            w = min(w, ctx.max_pg)
        return w
    if nt in _JOINS:
        outer = [k for k in kids if k.get("Parent Relationship") == "Outer"]
        return partial_workers(outer[0], ctx) if outer else None
    if nt in ("Gather", "Gather Merge"):
        return 0
    src = _input(node)
    if src is not None:
        return partial_workers(src, ctx)
    return 0


def _limit_above(parent_chain):
    """``limit_tuples`` the planner gives a sort producing the final ordering:
    the nearest ``Limit`` reached through ``Gather Merge`` / ``Result`` only."""
    for anc in reversed(parent_chain):
        nt = anc.get("Node Type")
        if nt == "Limit":
            return float(anc.get("Plan Rows") or -1.0)
        if nt not in ("Gather Merge", "Result"):
            return -1.0
    return -1.0


def node_spills(node, parent_chain, ctx):
    """The planner's spill verdict for ONE operator (``None`` = no spill test
    for this operator). ``parent_chain``: its ancestors, root first."""
    nt = node.get("Node Type")
    rows = float(node.get("Plan Rows") or 0.0)
    width = int(node.get("Plan Width") or 0)
    if nt == "Sort":
        src = _input(node) or node
        return sort_spills(float(src.get("Plan Rows") or rows),
                           int(src.get("Plan Width") or width), ctx.wm,
                           _limit_above(parent_chain))
    if nt == "Materialize":
        parent = parent_chain[-1] if parent_chain else None
        if (parent is not None and parent.get("Node Type") == "Merge Join"
                and node.get("Parent Relationship") == "Inner"):
            # createplan.c: a merge join's inner Material is assumed NOT to
            # spill (charged cpu_operator_cost per tuple only) -- no spill test.
            return None
        return material_spills(rows, width, ctx.wm)
    if nt == "Hash":
        parent = parent_chain[-1] if parent_chain else None
        parallel = bool(node.get("Parallel Aware"))
        ntuples, outer_w = rows, 0
        if parallel and parent is not None:
            src = _input(node)
            inner_w = partial_workers(src, ctx) if src is not None else None
            outer = [k for k in _children(parent)
                     if k.get("Parent Relationship") == "Outer"]
            outer_w = partial_workers(outer[0], ctx) if outer else None
            gw = next((int(a.get("Workers Planned") or 0) for a in reversed(parent_chain)
                       if a.get("Node Type") in ("Gather", "Gather Merge")), 0)
            inner_w = gw if inner_w is None else inner_w
            outer_w = gw if outer_w is None else outer_w
            ntuples = rows * _parallel_divisor(inner_w, ctx.leader)
        return hash_numbatches(ntuples, width, ctx.wm, ctx.hm,
                               try_combined_hash_mem=parallel,
                               parallel_workers=outer_w) > 1
    if nt == "Aggregate" and node.get("Strategy") in ("Hashed", "Mixed"):
        return int(node.get("Planned Partitions") or 0) > 0
    return None


def plan_spills(plan, ctx, skip=None):
    """Planner-predicted spills of one plan (the ``Plan`` dict of
    ``EXPLAIN (FORMAT JSON)``). Returns ``(spills, nodes)``: ``nodes`` lists the
    node types predicted to spill. ``skip``: a predicate ``node -> bool``;
    matching subtrees are not tested (e.g. the prefix's CTE InitPlans when
    costing only the loop query)."""
    found = []

    def visit(node, chain):
        if skip is not None and skip(node):
            return
        if node_spills(node, chain, ctx):
            found.append(node.get("Node Type"))
        for ch in _children(node):
            visit(ch, chain + [node])

    visit(plan, [])
    return bool(found), found
