"""Prefix handling: inline (no table materialization).

The caller's ``prefix`` (typically a ``WITH name AS (...)`` CTE) is
yielded unchanged, so it is inlined into every rendered query and duckdb
re-evaluates it on every SELECT.

    @contextmanager
    materialize_prefix(conn, prefix: str, ratio: float = 1.0, logger=None) -> str
        Yields the SQL string to prepend before each rendered query.
        ``ratio`` is accepted but unused here. ``logger`` is an optional
        timing logger; when present, the (no-op) materialization is
        bracketed by ``materialize_start`` / ``materialize_end`` events,
        emitted before ``yield``.
"""
from __future__ import annotations

from contextlib import contextmanager


@contextmanager
def materialize_prefix(conn, prefix, ratio=1.0, logger=None):
    """Yield the prefix unchanged (inlined into each query); ``ratio`` unused."""
    kind = "full" if ratio >= 1.0 else "sample"
    if logger is not None:
        logger.event("materialize_start", ratio=ratio, kind=kind, materialized=False)
        logger.event("materialize_end", ratio=ratio, kind=kind, materialized=False)
    yield prefix
