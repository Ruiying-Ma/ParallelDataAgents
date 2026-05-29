"""Execute the rendered query chunks and combine their results.

Makes a single pass over the data at full ratio (1.0) and returns one
concatenated ``pandas.DataFrame``.

    run_passes(conn, prefix, chunks, sql_params, logger=None)
        Executes ``chunks`` against ``conn`` (composing prefix + the
        ``UNION ALL``-joined chunk per chunk) and returns a single
        ``pandas.DataFrame``. ``logger`` is an optional timing logger;
        when present the run is bracketed by ``loop_start`` /
        ``loop_end`` events and each chunk by ``batch_start`` /
        ``batch_end`` events.
"""
from __future__ import annotations

import pandas as _pd

from . import _materialize

# Parts within a chunk are fused with this fixed set operator.
_SEPARATOR = "\nUNION ALL\n"


def run_passes(conn, prefix, chunks, sql_params, logger=None):
    """Single pass at ratio 1.0; return a single DataFrame."""
    if logger is not None:
        logger.event("loop_start")
    try:
        with _materialize.materialize_prefix(conn, prefix, 1.0, logger=logger) as eff_prefix:
            dfs = []
            for i, chunk in enumerate(chunks):
                if logger is not None:
                    logger.event("batch_start", ratio=1.0, batch_index=i, n_parts=len(chunk))
                sql = eff_prefix + _SEPARATOR.join(chunk)
                dfs.append(conn.execute(sql, sql_params).df())
                if logger is not None:
                    logger.event("batch_end", ratio=1.0, batch_index=i, n_parts=len(chunk))

        return _pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]
    finally:
        if logger is not None:
            logger.event("loop_end")
