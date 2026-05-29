"""Multi-ratio streaming sampler.

Streams results at several sampling ratios, yielding ``(ratio, df)``
per chunk so the caller can read the freshest partial result and break
out early. ``con.loop(...)`` therefore returns a generator rather than a
single DataFrame. Each ``(ratio, df)`` is also ``print``-ed as it is
yielded, so progress is visible even without consuming the generator.

The process is:

  1. Materialize the FULL table once up front, by calling
     ``_materialize.materialize_prefix(conn, prefix, 1.0)``. This
     (re)builds the table from the current prefix body and leaves it in
     place for every pass below.

  2. For each sampling ratio in INCREASING order
     (``ratios = [0.1, 1.0]``):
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


_SAMPLE_RATIOS = (0.1, 1.0)

# Parts within a chunk are fused with this fixed set operator.
_SEPARATOR = "\nUNION ALL\n"


def run_passes(conn, prefix, chunks, sql_params, logger=None):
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
            # keeps referring to a live table for the passes below.
            with _materialize.materialize_prefix(conn, prefix, 1.0, logger=logger) as full_prefix:
                pass

            # Step 2: sampling ratios in increasing order.
            for ratio in _SAMPLE_RATIOS:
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
