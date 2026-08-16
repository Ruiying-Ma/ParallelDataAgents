"""Loop orchestrator.

Renders the template into per-combination SQL parts, groups them into
batched chunks (``_chunker.make_chunks``), and runs them
(``_sample.run_passes``). The connection is ALREADY backed by the sample
database (see ``__init__.connect``), so ``_sample.run_passes`` loops the sweep
over it directly and — when ``top_k`` / ``top_p`` are given — re-runs only the
surviving queries over the full data, which it opens on demand from the
connection's retained original path.

Three keyword-only arguments configure trimming / ordering. They are consumed
here — pulled out of the rendered kwargs so they are never mistaken for a
``{...}`` loop variable or a ``$name`` SQL parameter — and forwarded to
``_sample.run_passes``:

  * ``top_k``    — ratio in ``[0, 1)`` of the ranked results to keep (requires
                   ``order_by``).
  * ``top_p``    — list of ``(column, threshold)`` pairs, every column also in
                   ``order_by`` (requires ``order_by``).
  * ``order_by`` — list of ``(column, "asc"|"desc")`` pairs (a bare
                   ``"column"`` string is ascending).

With ``top_k`` and ``top_p`` together, their selections are intersected.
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
    top_k: float | None = None,
    top_p: list | None = None,
    order_by: list | None = None,
    **kwargs: Any,
):
    """Execute a templated loop over the sample database this connection is
    backed by, optionally trimming to the top queries and re-running them on
    the full data. Returns a single ``pandas.DataFrame``. See
    ``_sample.run_passes`` and ``duckloop_readme.md`` for the full contract.

    Timing events are recorded automatically (see ``_log``); there is no
    caller-facing knob for this.
    """
    parts, sql_params, param_keys, param_combos = _render_parts(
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
        top_p=top_p,
        order_by=order_by,
        param_keys=param_keys,
        param_combos=param_combos,
        original_path=getattr(self, "_original_path", None),
        large_path=getattr(self, "_large_path", None),
        threads=getattr(self, "_threads", None),
        memory_limit=getattr(self, "_memory_limit", None),
    )
