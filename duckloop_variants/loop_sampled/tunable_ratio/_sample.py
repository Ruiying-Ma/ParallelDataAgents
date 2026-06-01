"""Tunable-ratio streaming sampler.

Streams results at one or two sampling ratios, yielding ``(ratio, df)``
per chunk so the caller can read the freshest partial result and break
out early. ``con.loop(...)`` therefore returns a generator rather than a
single DataFrame. Each ``(ratio, df)`` is also ``print``-ed as it is
yielded, so progress is visible even without consuming the generator.

The caller bounds the sampling by passing ``sample_ratio`` to
``con.loop(...)``, which is forwarded down to ``run_passes`` here. The
ratios actually run are derived from it:

  * ``sample_ratio <= 0.1`` — a single pass at ``sample_ratio``.
  * ``sample_ratio  > 0.1`` — ``0.1`` first (a cheap preview), then
    ``sample_ratio``.

The process is:

  1. Materialize the FULL table once up front, by calling
     ``_materialize.materialize_prefix(conn, prefix, 1.0)``. This
     (re)builds the table from the current prefix body and leaves it in
     place for every pass below; the sample tables are Bernoulli-sampled
     from it.

  2. For each derived sampling ratio in INCREASING order:
       * ``ratio < 1.0`` — call ``materialize_prefix(conn, prefix,
         ratio)`` to build a separately-named sample table by
         Bernoulli-sampling the full table (not by re-running the prefix
         body), then loop over that sample.
       * ``ratio >= 1.0`` — the full table is already materialized, so
         loop over it directly.

When ``prefix`` is not a materializable single-CTE form, it is used
as-is and ``ratio`` has no statistical effect (every pass sees the full
data).
"""
from __future__ import annotations

from . import _materialize


# Upper-bound ratio used when the caller does not pass ``sample_ratio``
# to ``con.loop(...)``. ``1.0`` means the final pass runs over the full
# table.
DEFAULT_SAMPLE_RATIO = 1.0

# Cheap preview ratio run first whenever ``sample_ratio`` exceeds it.
_PREVIEW_RATIO = 0.1

# Parts within a chunk are fused with this fixed set operator.
_SEPARATOR = "\nUNION ALL\n"


def _ratios_for(sample_ratio):
    """Derive the increasing list of ratios to stream for the agent's
    requested ``sample_ratio``.

      * ``sample_ratio <= 0.1`` — only ``[sample_ratio]``.
      * ``sample_ratio  > 0.1`` — ``[0.1, sample_ratio]``.
    """
    if sample_ratio <= _PREVIEW_RATIO:
        return [sample_ratio]
    return [_PREVIEW_RATIO, sample_ratio]


def run_passes(conn, prefix, chunks, sql_params, logger=None,
               sample_ratio=DEFAULT_SAMPLE_RATIO):
    ratios = _ratios_for(sample_ratio)

    def gen():
        # loop_start / loop_end are emitted from inside the generator so
        # they bracket the actual streamed execution; loop_end lives in a
        # ``finally`` so it still fires if the generator is exhausted OR
        # closed / broken out of mid-stream (GeneratorExit).
        if logger is not None:
            logger.event("loop_start")
        try:
            # Step 1: materialize the full table once up front (CREATE OR
            # REPLACE). Nothing is dropped on exit, so ``full_prefix``
            # keeps referring to a live table — the sample tables below
            # are Bernoulli-sampled from it.
            with _materialize.materialize_prefix(conn, prefix, 1.0, logger=logger) as full_prefix:
                pass

            # Step 2: derived sampling ratios in increasing order.
            for ratio in ratios:
                if ratio >= 1.0:
                    # Full table already materialized in step 1 — loop over it.
                    for i, chunk in enumerate(chunks):
                        if logger is not None:
                            logger.event("batch_start", ratio=ratio, batch_index=i, n_parts=len(chunk))
                        sql = full_prefix + _SEPARATOR.join(chunk)
                        df = conn.execute(sql, sql_params).df()
                        if logger is not None:
                            logger.event("batch_end", ratio=ratio, batch_index=i, n_parts=len(chunk))
                        print((ratio, df))
                        yield ratio, df
                else:
                    # Materialize the sample (from the full table), then
                    # loop over the sample.
                    with _materialize.materialize_prefix(conn, prefix, ratio, logger=logger) as eff_prefix:
                        for i, chunk in enumerate(chunks):
                            if logger is not None:
                                logger.event("batch_start", ratio=ratio, batch_index=i, n_parts=len(chunk))
                            sql = eff_prefix + _SEPARATOR.join(chunk)
                            df = conn.execute(sql, sql_params).df()
                            if logger is not None:
                                logger.event("batch_end", ratio=ratio, batch_index=i, n_parts=len(chunk))
                            print((ratio, df))
                            yield ratio, df
        finally:
            if logger is not None:
                logger.event("loop_end")

    return gen()
