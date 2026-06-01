"""Direct-ratio streaming sampler.

Streams results at a single agent-specified sampling ratio, yielding
``(ratio, df)`` per chunk so the caller can read the freshest partial
result and break out early. ``con.loop(...)`` therefore returns a
generator rather than a single DataFrame. Each ``(ratio, df)`` is also
``print``-ed as it is yielded, so progress is visible even without
consuming the generator.

The caller sets the sampling fraction by passing ``sample_ratio`` to
``con.loop(...)``, which is forwarded down to ``run_passes`` here. The
sweep runs exactly ONE pass, at ``sample_ratio``.

The process is:

  1. Materialize the FULL table once up front, by calling
     ``_materialize.materialize_prefix(conn, prefix, 1.0)``. This
     (re)builds the table from the current prefix body and leaves it in
     place for the pass below; a sample table is Bernoulli-sampled from
     it.

  2. Run the single pass at ``sample_ratio``:
       * ``sample_ratio < 1.0`` — call ``materialize_prefix(conn,
         prefix, sample_ratio)`` to build a separately-named sample
         table by Bernoulli-sampling the full table (not by re-running
         the prefix body), then loop over that sample.
       * ``sample_ratio >= 1.0`` — the full table is already
         materialized, so loop over it directly.

When ``prefix`` is not a materializable single-CTE form, it is used
as-is and ``ratio`` has no statistical effect (the pass sees the full
data).
"""
from __future__ import annotations

from . import _materialize


# Sampling fraction used when the caller does not pass ``sample_ratio``
# to ``con.loop(...)``. ``1.0`` means the single pass runs over the full
# table.
DEFAULT_SAMPLE_RATIO = 1.0

# Parts within a chunk are fused with this fixed set operator.
_SEPARATOR = "\nUNION ALL\n"


def run_passes(conn, prefix, chunks, sql_params, logger=None,
               sample_ratio=DEFAULT_SAMPLE_RATIO):
    # Exactly one pass, at the caller's requested fraction.
    ratios = [sample_ratio]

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
            # keeps referring to a live table — the sample table below is
            # Bernoulli-sampled from it.
            with _materialize.materialize_prefix(conn, prefix, 1.0, logger=logger) as full_prefix:
                pass

            # Step 2: the single sampling pass.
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
