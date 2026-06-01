"""Loop orchestrator.

Renders the template into per-combination SQL parts, groups them into
chunks (``_chunker.make_chunks``), and runs them
(``_sample.run_passes``). ``_sample.run_passes`` in turn invokes
``_materialize.materialize_prefix`` for the prefix; it is not called
directly here.

A ``sample_ratio`` keyword-only argument bounds how much of the data
each pass samples. It is consumed here — pulled out of the rendered
kwargs so it is never mistaken for a ``{...}`` loop variable or a
``$name`` SQL parameter — and forwarded to ``_sample.run_passes``, which
derives the sampling ratios to stream from it.
"""
from __future__ import annotations

from typing import Any, Callable

from . import _chunker, _log, _sample
from ._render import _render_parts

# Kept in sync with ``_sample.DEFAULT_SAMPLE_RATIO``. Defined locally
# rather than imported because the overlay patches only ``run_passes``
# onto ``duckloop._sample``, so the variant's module-level constants are
# not visible through ``from . import _sample`` here.
DEFAULT_SAMPLE_RATIO = 1.0


def loop(
    self,
    template: str,
    *,
    prefix: str = "",
    where: Callable[..., bool] | None = None,
    distinct: bool = False,
    sample_ratio: float = DEFAULT_SAMPLE_RATIO,
    **kwargs: Any,
):
    """Execute a templated loop, streaming ``(ratio, df)`` tuples.

    ``sample_ratio`` bounds the sampling: passes are run at ``0.1`` then
    ``sample_ratio`` (or only ``sample_ratio`` when it is ``<= 0.1``).
    See the user-facing docstring on ``LoopConnection.loop`` and
    ``duckloop_readme.md`` for the rest of the contract.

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
        sample_ratio=sample_ratio,
    )
