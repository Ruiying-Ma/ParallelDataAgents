"""Indexing, ranking and top_k / top_p selection for pgloop (engine-neutral).

Copied VERBATIM from ``duckloop_variants/loop_sample_db/wrap_pool/_sample.py``
(``_index_survivors`` + the "indexing helpers" block). Pure pandas over the
result frames; no database access.
"""
from __future__ import annotations

import pandas as _pd

from . import _chunker
from ._ui import _QIDX

def _index_survivors(run_indices, parts):
    """Chunk ``parts[i] for i in run_indices`` into batches, each tagged with its
    ORIGINAL index so ranking / row attribution stays stable across passes."""
    sub_parts = [parts[i] for i in run_indices]
    chunks = _chunker.make_chunks(sub_parts)
    out, pos = [], 0
    for chunk in chunks:
        out.append([(run_indices[pos + j], p) for j, p in enumerate(chunk)])
        pos += len(chunk)
    return out


# ── indexing helpers ─────────────────────────────────────────────────────────

def _index_chunks(chunks):
    """Pair each part with its global (flat) query index, preserving grouping:
    ``[[p0, p1], [p2]] -> [[(0,p0),(1,p1)], [(2,p2)]]``."""
    out, gidx = [], 0
    for chunk in chunks:
        out.append([(gidx + j, part) for j, part in enumerate(chunk)])
        gidx += len(chunk)
    return out


# ── ranking / selection over one-row-per-query frames ────────────────────────

def _one_row_per_query(combined, n_queries):
    """True iff every query produced exactly one row."""
    counts = combined[_QIDX].value_counts()
    return len(counts) == n_queries and not (counts != 1).any()


def _rank(combined, order_cols):
    """Sort a one-row-per-query frame by ``order_cols`` (``_QIDX`` breaks ties
    so the order is deterministic)."""
    key_cols = [c for c, _ in order_cols]
    ascending = [d == "asc" for _, d in order_cols]
    return combined.sort_values(
        by=key_cols + [_QIDX], ascending=ascending + [True], kind="mergesort"
    ).reset_index(drop=True)


def _candidate_tracker(qids, param_keys, param_combos):
    """Build the candidate-tracker frame: one column per loop variable (named
    exactly as the ``con.loop`` kwarg), each row valued with that query's
    loop-variable combination, mapped from its ``_QIDX`` (= the global part
    index into ``param_combos``). Returns ``None`` when there are no loop
    variables (e.g. a template with no ``{name}`` placeholders).

    Multi-row collapse: when a query spans several consecutive rows (a
    ``GROUP BY`` result), only the FIRST row of that run carries the combo
    values; the trailing rows are left blank ('') so the tracker reads like a
    grouped display instead of repeating the same candidate on every row. A
    genuinely unknown query (``_QIDX`` out of range / unparseable) stays
    ``None`` — distinct from the intentional '' of a same-query repeat."""
    if not param_keys or param_combos is None:
        return None
    n = len(param_combos)
    unknown = (None,) * len(param_keys)
    repeat = ("",) * len(param_keys)
    rows = []
    prev = object()  # sentinel: never equal to a real query index
    for q in qids:
        try:
            qi = int(q)
            combo = tuple(param_combos[qi]) if 0 <= qi < n else unknown
        except (TypeError, ValueError):
            qi, combo = None, unknown
        rows.append(repeat if (qi is not None and qi == prev) else combo)
        prev = qi
    return _pd.DataFrame(rows, columns=list(param_keys))


def _finalize(combined, order_cols, param_keys=None, param_combos=None):
    """Drop the internal ``_QIDX`` tag and return the rows, PREPENDED with the
    candidate-tracker columns (one per loop variable, named as the ``con.loop``
    kwarg, valued with each row's swept combination) so every printed/returned
    result identifies which candidate produced each row — the template need not
    emit any label. When ``order_by`` was given AND all its columns are present,
    sort by it first (``_QIDX`` breaks ties) so an untrimmed / short-circuit /
    fallback return still honors ``order_by``. The order_by columns may be ABSENT
    on the multi-row fallback (whose query schema can differ from the aggregate
    case) — then the rows are returned unsorted rather than raising."""
    if order_cols is not None:
        key_cols = [c for c, _ in order_cols]
        if all(c in combined.columns for c in key_cols):
            combined = _rank(combined, order_cols)
    combined = combined.reset_index(drop=True)
    tracker = _candidate_tracker(combined[_QIDX].tolist(), param_keys, param_combos)
    out = combined.drop(columns=[_QIDX]).reset_index(drop=True)
    if tracker is not None:
        out = _pd.concat([tracker, out], axis=1)
    return out


def _keys_equal(a, b):
    """Row-key equality treating NULL == NULL as equal. NA-safe: handles float
    ``NaN`` *and* pandas nullable ``pd.NA`` (an ``order_by`` column that is SQL
    NULL — e.g. ``MAX(...)`` over an empty group — arrives as ``pd.NA``, and
    ``pd.NA != y`` returns ``pd.NA``, whose truth value would raise
    "boolean value of NA is ambiguous")."""
    for x, y in zip(a, b):
        xn, yn = _pd.isna(x), _pd.isna(y)
        if xn or yn:
            if xn != yn:
                return False        # exactly one is null -> not equal
            continue                # both null -> equal
        if x != y:
            return False
    return True


def _topk_m(k, result_size):
    """Row target for a ``top_k`` ratio: ``int(k * result_size)`` (no floor).

    Computed ONCE from the sample loop's result size and reused for the
    full-data pass, so re-selecting on the (smaller) survivor set never
    shrinks the target further. A target of ``0`` is handled by the caller
    (it short-circuits to returning all sample rows)."""
    return int(k * result_size)


def _select_top_k(ranked, key_cols, m):
    """Return the set of ``_QIDX`` kept by the ``top_k`` rule for a target of
    ``m`` rows (whole tied-value groups; top group always included in full)."""
    n = len(ranked)
    keys = list(ranked[key_cols].itertuples(index=False, name=None))
    qids = ranked[_QIDX].tolist()
    selected = []
    cum = 0
    i = 0
    first = True
    while i < n:
        j = i
        while j < n and _keys_equal(keys[j], keys[i]):
            j += 1
        size = j - i
        if first or cum + size <= m:
            selected.extend(qids[i:j])
            cum += size
            first = False
            i = j
        else:
            break
    return set(selected)


def _select_top_p(ranked, order_cols, top_p_pairs):
    """Return the set of ``_QIDX`` kept by scanning ``order_by`` columns and
    narrowing to rows within each column's ``top_p`` threshold."""
    thresholds = dict(top_p_pairs)
    cur = ranked
    for col, direction in order_cols:
        if col in thresholds:
            p = thresholds[col]
            mask = (cur[col] <= p) if direction == "asc" else (cur[col] >= p)
            # A NULL (pd.NA) value is "unknown" -> treat as NOT within the
            # threshold. Also avoids boolean-indexing with a nullable mask that
            # still holds NA ("Cannot mask with ... NA" in modern pandas).
            cur = cur[mask.fillna(False).astype(bool)]
    return set(cur[_QIDX].tolist())


def _selected_indices(ranked, order_cols, m, top_p_pairs):
    """Combine ``top_k`` / ``top_p`` selections (their **intersection** when
    both are given). ``m`` is the ``top_k`` row target (``None`` when
    ``top_k`` is not set). The result may be empty — no row is force-kept."""
    key_cols = [c for c, _ in order_cols]
    sets = []
    if m is not None:
        sets.append(_select_top_k(ranked, key_cols, m))
    if top_p_pairs is not None:
        sets.append(_select_top_p(ranked, order_cols, top_p_pairs))
    if sets:
        return set.intersection(*sets)
    # Neither knob constrains (should not happen once trimming is requested):
    # no restriction — keep every query.
    return set(ranked[_QIDX].tolist())


# ── entry point ──────────────────────────────────────────────────────────────

def _survivor_desc(trimmed, top_k, top_p, n):
    """Human label for a surviving query set at a gate prompt."""
    if not trimmed:
        return f"all {n} queries"
    labels, values = [], []
    if top_k is not None:
        labels.append("top_k"); values.append(f"{top_k:g}")
    if top_p is not None:
        labels.append("top_p"); values.append(f"{top_p}")
    return f"the {'/'.join(labels)}={'/'.join(values)} ({n}) queries"
