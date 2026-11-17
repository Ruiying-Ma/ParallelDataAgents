"""Loop orchestrator (pgloop).

Renders the template into per-combination SQL parts, groups them into chunks
(``_chunker.make_chunks``: the first chunk is the first-batch pause), and runs
them through ``_passes.run_passes``. Identical to duckloop's wrap_pool ``loop``
minus the DuckDB keyword autofix (PostgreSQL accepts almost every keyword as a
bare column alias; a real syntax error reaches the caller as PostgreSQL reports
it).

``top_k`` / ``top_p`` / ``order_by`` are consumed here -- pulled out of the
rendered kwargs so they are never mistaken for a ``{...}`` loop variable or a
``%(name)s`` SQL parameter -- and forwarded to ``_passes.run_passes``.
"""
from __future__ import annotations

from typing import Any, Callable

from . import _chunker, _log, _passes
from ._render import _render_parts


def loop(
    self,
    template: str,
    *,
    prefix: str = "",
    where: Callable[..., bool] | None = None,
    distinct: bool = False,
    top_k: float | None = None,
    top_p: list | None = None,
    order_by: list | None = None,
    **kwargs: Any,
):
    """Execute a templated loop over the sample databases, optionally trimming
    to the top queries and re-running them on the next tier. Returns a single
    ``pandas.DataFrame``. See ``_passes.run_passes`` and the README."""
    parts, sql_params, param_keys, param_combos = _render_parts(
        template, where=where, distinct=distinct, **kwargs)
    chunks = _chunker.make_chunks(parts)
    logger = _log.start_loop()
    return _passes.run_passes(
        self,
        prefix=prefix,
        chunks=chunks,
        sql_params=sql_params,
        logger=logger,
        top_k=top_k,
        top_p=top_p,
        order_by=order_by,
        param_keys=param_keys,
        param_combos=param_combos,
    )
