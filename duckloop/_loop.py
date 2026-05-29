"""Loop orchestrator.

Renders the template into per-combination SQL parts, groups them into
chunks (``_chunker.make_chunks``), and runs them
(``_sample.run_passes``). ``_sample.run_passes`` in turn invokes
``_materialize.materialize_prefix`` for the prefix; it is not called
directly here.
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
    """Execute a templated loop. See the user-facing docstring on
    ``LoopConnection.loop`` and ``duckloop_readme.md`` for the return
    shape.

    Timing events are recorded automatically (see ``_log``); there is no
    caller-facing knob for this.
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
