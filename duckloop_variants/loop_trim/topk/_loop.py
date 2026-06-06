"""Loop orchestrator (top-k trim variant).

Renders the template into per-combination SQL parts, groups them into
chunks (``_chunker.make_chunks``), and runs them (``_sample.run_passes``).
``_sample.run_passes`` in turn invokes ``_materialize.materialize_prefix``
for the prefix; it is not called directly here.

Two optional keyword-only arguments configure trimming / ordering. They
are consumed here — pulled out of the rendered kwargs so they are never
mistaken for a ``{...}`` loop variable or a ``$name`` SQL parameter — and
forwarded to ``_sample.run_passes``:

  * ``top_k`` — how many queries' outputs to keep (requires ``order_by``).
  * ``order_by`` — a list of ``(column, "asc" | "desc")`` pairs (an
    ``ORDER BY`` over the queries' shared output schema); a bare
    ``"column"`` string is read as ascending.

With neither, the full sweep is returned untrimmed; with ``order_by``
alone, the full sweep is returned globally sorted; with both, only the
top-``top_k`` queries are returned. See ``_sample.run_passes``.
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
    top_k: int | None = None,
    order_by: list | None = None,
    **kwargs: Any,
):
    """Execute a templated loop, optionally trimmed/ordered by ``order_by``.

    With both ``top_k`` and ``order_by``, the sweep is pruned with a cheap
    1% sample and only the top-``top_k`` queries (ties included) are run
    over the full table and returned. With ``order_by`` alone, the full
    sweep is returned globally sorted; with neither, it is returned
    untrimmed. ``top_k`` without ``order_by`` is an error. Always returns a
    single ``pandas.DataFrame``. See the user-facing docstring on
    ``LoopConnection.loop`` and ``duckloop_readme.md`` for the rest of the
    contract.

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
        top_k=top_k,
        order_by=order_by,
    )
