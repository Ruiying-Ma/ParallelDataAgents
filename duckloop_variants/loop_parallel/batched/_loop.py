"""Loop orchestrator with UNION-ALL batching.

Renders the template into per-combination SQL parts, groups them into
fixed-size batches (``_chunker.make_chunks``), and runs them
(``_sample.run_passes``) so duckdb executes one ``UNION ALL`` query per
batch — reducing round-trips for large sweeps. ``_sample.run_passes``
invokes ``_materialize.materialize_prefix`` for the prefix.
"""
from __future__ import annotations

from typing import Any, Callable

from . import _chunker, _log, _sample
from ._render import _render_parts


def loop(
    self,
    template: str,
    *,
    prefix: str = "",
    where: Callable[..., bool] | None = None,
    distinct: bool = False,
    **kwargs: Any,
):
    """Execute a templated loop with UNION-ALL batching. See the
    user-facing docstring on ``LoopConnection.loop`` and
    ``duckloop_readme.md`` for the return shape.

    Parts are grouped into batches of 4 and executed as one
    ``UNION ALL`` query per batch.
    """
    parts, sql_params = _render_parts(
        template, where=where, distinct=distinct, **kwargs
    )
    chunks = _chunker.make_chunks(parts)
    logger = _log.start_loop()
    return _sample.run_passes(
        self._conn,
        prefix=prefix,
        chunks=chunks,
        sql_params=sql_params,
        logger=logger,
    )
