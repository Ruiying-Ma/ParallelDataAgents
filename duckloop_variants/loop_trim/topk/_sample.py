"""Top-k trimming runner.

Optionally keeps only the ``top_k`` queries that rank highest under an
agent-specified ORDER BY, pruning the candidate set with a cheap 1%
sample first. ``con.loop(...)`` always returns a single
``pandas.DataFrame``.

The caller drives this through two **optional** ``con.loop(...)`` keyword
arguments, forwarded down here:

  * ``top_k`` — how many queries' outputs to keep.
  * ``order_by`` — a list of ``(column, "asc" | "desc")`` pairs naming
    the output columns to rank/sort by (an ``ORDER BY`` clause: the
    queries share one output schema, so the same columns apply to all). A
    bare ``"column"`` string is read as ascending.

Three modes, by which arguments are given:

  * **neither** — run the full sweep and return every query's rows,
    untrimmed, in sweep order (the dumb default behaviour).
  * **``order_by`` only** — run the full sweep and return every row,
    globally sorted by ``order_by``; nothing is trimmed.
  * **both** — prune to the top-``top_k`` queries by ``order_by`` (the
    mechanism below) and return their full-table rows.

Passing ``top_k`` without ``order_by`` is an error: there is no ranking
to take the top of.

The trimming mode (both given) assumes **one row per query** — the common
aggregate-per-query shape, where each rendered SELECT returns a single
summary row that the ORDER BY can rank directly.

Mechanism (trimming mode):

  1. Resolve the prefix exactly like the sampling variants: a
     ``WITH name AS ( body )`` CTE is materialized once up front
     (permanently or as a session-scoped table, depending on how the
     package was assembled; if no materializer is active the body is
     left inline and the prune pass then runs on the full data); a bare
     table/view name is used directly; anything else is inlined.
  2. Bernoulli-sample the resolved table into a 1% TEMP table
     (``sample_ratio = 0.01``) and run every query over the sample.
  3. Rank the sample's one-row-per-query results by ``order_by`` and
     keep the top ``4 * top_k`` queries — a small superset of the
     eventual winners. This relies on the sample ranking the true
     winners near the top; a winner the sample mis-ranks below the
     cutoff is dropped.
  4. Re-run only those surviving queries over the FULL table, rank
     again, and return the top-``top_k`` queries' rows as the result.

Ties are kept (like SQL ``ORDER BY ... LIMIT k WITH TIES``): if the query
at a cutoff shares its ``order_by`` key with later queries, those are
kept too. So the sample pass may keep more than ``4 * top_k`` candidates,
and the final result may contain more than ``top_k`` rows. Ties are judged on the ``order_by`` columns alone; rows
are still emitted in a deterministic order (query index breaks ties for
ordering only, never for inclusion).

Sample tables are always created as TEMP tables, so trimming adds no
permanent state and never needs write access beyond what materializing a
CTE body already requires. An existing table named as ``prefix`` is
never modified; only the sample table is created.

Fallback. If any query returns a number of rows other than one (so a
single ORDER BY row cannot rank it), trimming is abandoned and every
query is run over the full table and concatenated — the dumb default
behaviour. ``top_k`` / ``order_by`` then have no effect. The check runs
on the sample first and again on the full-table survivors, so a query
that is one-row on the sample but not on the full table still falls back
safely.
"""
from __future__ import annotations

import re

import pandas as _pd

from . import _chunker, _materialize


# Fixed pruning fraction: the prune pass always runs over a 1% sample.
SAMPLE_RATIO = 0.01

# How many candidates (as a multiple of ``top_k``) survive the prune pass and
# are re-run over the full table. Aggressive: only ``4 * top_k`` queries hit
# the full data, decoupled from ``SAMPLE_RATIO`` (which only sets the cheap
# prune-pass cost). A tighter margin than ``top_k / SAMPLE_RATIO`` would give —
# faster, but it relies on the sample ranking the true winners near the top.
FULL_KEEP_FACTOR = 4

# Parts within a chunk are fused with this fixed set operator.
_SEPARATOR = "\nUNION ALL\n"

# Synthetic column that tags each result row with the index of the query
# that produced it, so a chunk's ``UNION ALL``-ed rows stay attributable
# to individual queries (needed to rank and pick the top-k queries). It is
# dropped before the result is returned.
_QIDX = "__dl_qidx__"

# A single ``WITH name AS ( body )`` prefix; a bare identifier; and a
# schema-qualified identifier (which is rejected).
_PREFIX_CTE_RE = re.compile(
    r"^\s*WITH\s+(\w+)\s+AS\s*\(\s*([\s\S]*)\s*\)\s*$",
    re.IGNORECASE,
)
_IDENT_RE = re.compile(r"^[A-Za-z_]\w*$")
_QUALIFIED_IDENT_RE = re.compile(r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)+$")


def _ratio_suffix(ratio):
    """SQL-identifier-safe suffix for a sampling ratio (0.01 -> '0_01')."""
    return f"{ratio:g}".replace(".", "_").replace("-", "_")


def _table_exists(conn, name):
    """True if a table or view named ``name`` exists in the connection."""
    n = conn.execute(
        "SELECT count(*) FROM ("
        "  SELECT table_name AS nm FROM duckdb_tables() "
        "  UNION ALL SELECT view_name FROM duckdb_views()"
        ") WHERE nm = ?",
        [name],
    ).fetchone()[0]
    return n > 0


def _resolve_source(conn, prefix, logger=None):
    """Resolve where the sweep reads from.

    Returns ``(name, full_eff)``:
      * ``name`` — the table to Bernoulli-sample for the prune pass, or
        ``None`` when sampling is not possible (the prune pass then runs
        over the full data via ``full_eff``).
      * ``full_eff`` — the prefix text to prepend for a full pass; ``""``
        when the data is a standalone table the template already names.

    A ``WITH name AS (...)`` prefix is materialized once up front; a bare
    table name is used directly with no materialization (so a read-only
    connection is enough); any other prefix is passed through unchanged.
    """
    text = prefix.strip() if prefix else ""
    m = _PREFIX_CTE_RE.match(prefix) if prefix else None

    if m:
        name = m.group(1)
        # Materialize the CTE body once. An empty effective prefix means a
        # real table named ``name`` now exists and can be sampled; a
        # non-empty one means the body was left inline (nothing to sample).
        with _materialize.materialize_prefix(conn, prefix, 1.0, logger=logger) as full_eff:
            pass
        return (name if full_eff == "" else None), full_eff

    if _IDENT_RE.match(text):
        name = text
        if not _table_exists(conn, name):
            raise ValueError(
                f"duckloop: prefix {name!r} looks like a table name but no "
                f"table or view of that name exists in this connection. Pass "
                f"an existing table name, or a 'WITH {name} AS (...)' CTE."
            )
        # Existing table — sample it directly; no materialization needed.
        return name, ""

    if _QUALIFIED_IDENT_RE.match(text):
        raise ValueError(
            f"duckloop: schema-qualified table prefix {text!r} is not "
            f"supported; use an unqualified table name or a "
            f"'WITH ... AS (...)' CTE."
        )

    # Neither a CTE nor a table name: inline it; sampling not possible.
    return None, prefix


def _temp_sample(conn, name, ratio, logger=None):
    """Bernoulli-sample ``name`` into a TEMP table and return the prefix
    that makes the template read the sample instead of the full table."""
    sample_name = f"{name}_{_ratio_suffix(ratio)}"
    if logger is not None:
        logger.event("materialize_start", ratio=ratio, kind="sample", table=sample_name)
    conn.execute(
        f"CREATE OR REPLACE TEMP TABLE {sample_name} AS "
        f"SELECT * FROM {name} USING SAMPLE {ratio * 100:g} PERCENT (bernoulli)"
    )
    if logger is not None:
        logger.event("materialize_end", ratio=ratio, kind="sample", table=sample_name)
    return f"WITH {name} AS (SELECT * FROM {sample_name})"


def _normalize_order_by(order_by):
    """Validate and normalize ``order_by`` into a list of ``(col, dir)``
    pairs with ``dir`` ∈ {``"asc"``, ``"desc"``}. A bare string entry is
    read as ascending."""
    if not order_by:
        raise ValueError(
            "duckloop: order_by must be a non-empty list of "
            "(column, 'asc'|'desc') pairs."
        )
    norm = []
    for item in order_by:
        if isinstance(item, str):
            col, direction = item, "asc"
        else:
            seq = tuple(item)
            col = seq[0]
            direction = seq[1] if len(seq) > 1 else "asc"
        direction = str(direction).strip().lower()
        if direction not in ("asc", "desc"):
            raise ValueError(
                f"duckloop: order_by direction must be 'asc' or 'desc', "
                f"got {direction!r} for column {col!r}."
            )
        norm.append((str(col), direction))
    return norm


def _wrap(idx, part):
    """Tag a query's rows with its index so a chunk's ``UNION ALL`` stays
    attributable to the query that produced each row."""
    return f"SELECT {idx} AS {_QIDX}, _dl.* FROM (\n{part}\n) AS _dl"


def _probe_columns(conn, eff_prefix, part, sql_params):
    """Return a representative query's output column names, run with no
    rows (``LIMIT 0``) so the probe never scans the data. Every looped
    query shares one output schema, so probing the first part is enough."""
    sql = eff_prefix + f"SELECT * FROM (\n{part}\n) AS _dl LIMIT 0"
    return list(conn.execute(sql, sql_params).df().columns)


def _index_chunks(chunks):
    """Pair each part with its global (flat) query index, preserving the
    chunker's grouping: ``[[p0, p1], [p2]] -> [[(0,p0),(1,p1)], [(2,p2)]]``."""
    out, gidx = [], 0
    for chunk in chunks:
        out.append([(gidx + j, part) for j, part in enumerate(chunk)])
        gidx += len(chunk)
    return out


def _run_chunks_indexed(conn, eff_prefix, indexed_chunks, sql_params, ratio, logger):
    """Run each chunk as a single batched ``UNION ALL`` query, tagging
    every row with the query index supplied alongside its part, and return
    the concatenated DataFrame (carrying ``_QIDX`` plus the user columns).
    ``indexed_chunks`` is a list of chunks, each a list of ``(index, part)``
    pairs (see :func:`_index_chunks`)."""
    dfs = []
    for batch_index, chunk in enumerate(indexed_chunks):
        wrapped = [_wrap(idx, part) for idx, part in chunk]
        if logger is not None:
            logger.event("batch_start", ratio=ratio, batch_index=batch_index, n_parts=len(chunk))
        df = conn.execute(eff_prefix + _SEPARATOR.join(wrapped), sql_params).df()
        if logger is not None:
            logger.event("batch_end", ratio=ratio, batch_index=batch_index, n_parts=len(chunk))
        dfs.append(df)
    return _pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]


def _top_with_ties(combined, n_queries, order_cols, limit):
    """Rank a one-row-per-query frame by ``order_cols`` and keep the top
    ``limit`` queries **with ties** — like SQL ``ORDER BY ... LIMIT limit
    WITH TIES``. If the query at the cutoff shares its ``order_by`` key
    with later queries, those are kept too, so the result can exceed
    ``limit``.

    Returns ``(query_indices, rows)`` — ``query_indices`` is the winning
    queries' indices best-first, ``rows`` is the same winners as a
    DataFrame with ``_QIDX`` dropped and ordered as ranked. Returns
    ``None`` when the one-row-per-query assumption does not hold (some
    query produced zero or several rows) — the signal to fall back."""
    counts = combined[_QIDX].value_counts()
    if len(counts) != n_queries or (counts != 1).any():
        return None
    key_cols = [c for c, _ in order_cols]
    ascending = [d == "asc" for _, d in order_cols]
    # Sort by the ranking keys; the query index is only a final tiebreak so
    # the OUTPUT order is deterministic — it never affects which queries
    # count as tied (ties are defined by ``order_by`` keys alone).
    s = combined.sort_values(
        by=key_cols + [_QIDX], ascending=ascending + [True]
    ).reset_index(drop=True)

    if len(s) > limit:
        # Group consecutive rows that share the same ranking key (NaN==NaN
        # counts as equal), then keep every group up to and including the
        # group that holds the limit-th row — that pulls in any ties at the
        # cutoff.
        changed = _pd.Series(False, index=s.index)
        for col in key_cols:
            cur, prev = s[col], s[col].shift()
            changed = changed | ((cur != prev) & ~(cur.isna() & prev.isna()))
        changed.iloc[0] = False
        group = changed.cumsum()
        s = s[group <= group.iloc[limit - 1]]

    query_indices = s[_QIDX].tolist()
    rows = s.drop(columns=[_QIDX]).reset_index(drop=True)
    return query_indices, rows


def _sort_result(combined, order_cols):
    """Globally sort the full combined result by ``order_cols`` — used when
    ``order_by`` is set but ``top_k`` is not (every row is kept, just
    ordered). A stable sort keeps the original query order for ties, so the
    output is deterministic."""
    cols = [c for c, _ in order_cols]
    ascending = [d == "asc" for _, d in order_cols]
    return combined.sort_values(
        by=cols, ascending=ascending, kind="mergesort"
    ).reset_index(drop=True)


def _run_full_untrimmed(conn, eff_prefix, chunks, sql_params, logger):
    """Run every query over the full table and concatenate — the dumb
    default behaviour, used when neither knob trims the sweep (and as the
    fallback when the one-row-per-query assumption fails). Batched: one
    ``UNION ALL`` query per chunk."""
    dfs = []
    for batch_index, chunk in enumerate(chunks):
        if logger is not None:
            logger.event("batch_start", ratio=1.0, batch_index=batch_index, n_parts=len(chunk))
        dfs.append(conn.execute(eff_prefix + _SEPARATOR.join(chunk), sql_params).df())
        if logger is not None:
            logger.event("batch_end", ratio=1.0, batch_index=batch_index, n_parts=len(chunk))
    return _pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]


def run_passes(conn, prefix, chunks, sql_params, logger=None,
               top_k=None, order_by=None):
    """Run a sweep, optionally trimmed and/or ordered by ``order_by``.

    Both knobs are optional; the mode depends on which are given:

      * **neither** — run the full sweep and return every query's rows,
        untrimmed, in sweep order.
      * **``order_by`` only** — run the full sweep and return every row,
        globally sorted by ``order_by`` (no trimming).
      * **both** — prune to the top-``top_k`` queries by ``order_by`` (1%
        sample first, ties included) and return their full-table rows.

    Passing ``top_k`` without ``order_by`` is an error. Always returns a
    single ``pandas.DataFrame``.
    """
    if top_k is not None and order_by is None:
        raise ValueError(
            "duckloop: top_k requires order_by — pass "
            "order_by=[(column, 'asc'|'desc'), ...] alongside top_k."
        )
    if top_k is not None:
        top_k = int(top_k)
        if top_k <= 0:
            raise ValueError(f"duckloop: top_k must be a positive integer, got {top_k!r}.")
    order_cols = _normalize_order_by(order_by) if order_by is not None else None

    parts = [p for chunk in chunks for p in chunk]
    n_queries = len(parts)

    if logger is not None:
        logger.event("loop_start")
    try:
        name, full_eff = _resolve_source(conn, prefix, logger=logger)

        # ---- validate order_by columns up front, before any sweep ----
        # A ``LIMIT 0`` probe over the full source binds the query's output
        # schema without scanning, so a typo'd order_by column fails fast
        # instead of after the whole sweep has run.
        if order_cols is not None:
            out_cols = _probe_columns(conn, full_eff, parts[0], sql_params)
            missing = [c for c, _ in order_cols if c not in out_cols]
            if missing:
                raise ValueError(
                    f"duckloop: order_by columns {missing} are not in the query "
                    f"output columns {out_cols}."
                )

        # ---- no top_k: run the full sweep over every query (then sort if
        #      order_by was given) ----
        if top_k is None:
            combined = _run_full_untrimmed(conn, full_eff, chunks, sql_params, logger)
            return combined if order_cols is None else _sort_result(combined, order_cols)

        # ---- top_k + order_by: prune to the top-k queries. Prune pass over
        #      a 1% sample (or the full data if the source can't be
        #      sampled), batched one query per chunk ----
        if name is not None:
            prune_prefix = _temp_sample(conn, name, SAMPLE_RATIO, logger=logger)
            prune_ratio = SAMPLE_RATIO
        else:
            prune_prefix = full_eff
            prune_ratio = 1.0
        combined = _run_chunks_indexed(
            conn, prune_prefix, _index_chunks(chunks), sql_params, prune_ratio, logger
        )

        # Keep a small superset of the eventual winners (ties included).
        keep = FULL_KEEP_FACTOR * top_k
        ranked = _top_with_ties(combined, n_queries, order_cols, keep)
        if ranked is None:
            # Some query was not one-row-per-query — abandon trimming.
            return _run_full_untrimmed(conn, full_eff, chunks, sql_params, logger)
        candidate_idx, _ = ranked
        candidate_parts = [parts[i] for i in candidate_idx]

        # ---- final pass over the full table for the survivors only,
        #      re-chunked so it batches the same way the sweep would ----
        # Pair each survivor with its ORIGINAL query index (not a fresh
        # 0..M index) so the final ranking's tiebreak stays deterministic.
        survivor_chunks = _chunker.make_chunks(candidate_parts)
        idx_it = iter(candidate_idx)
        survivor_indexed = [
            [(next(idx_it), part) for part in chunk] for chunk in survivor_chunks
        ]
        combined_full = _run_chunks_indexed(
            conn, full_eff, survivor_indexed, sql_params, 1.0, logger
        )
        ranked_full = _top_with_ties(
            combined_full, len(candidate_parts), order_cols, top_k
        )
        if ranked_full is None:
            # A survivor stopped being one-row on the full table — fall back.
            return _run_full_untrimmed(conn, full_eff, chunks, sql_params, logger)
        _, result = ranked_full
        return result
    finally:
        if logger is not None:
            logger.event("loop_end")
