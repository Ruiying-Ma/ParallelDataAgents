"""Tunable-ratio streaming sampler.

Streams results at one or two sampling ratios, yielding ``(ratio, df)``
per chunk so the caller can read the freshest partial result and break
out early. ``con.loop(...)`` therefore returns a generator rather than a
single DataFrame. Each ``(ratio, df)`` is also ``print``-ed as it is
yielded, so progress is visible even without consuming the generator.

The caller bounds the sampling by passing ``sample_ratio`` to
``con.loop(...)``, which is forwarded down here. The ratios actually run
are derived from it, in increasing order:

  * ``sample_ratio <= 0.1`` — a single pass at ``sample_ratio``.
  * ``sample_ratio  > 0.1`` — ``0.1`` first (a cheap preview), then
    ``sample_ratio``.

Sampling is wired through the loop's ``prefix``:

  * a ``WITH name AS ( body )`` CTE — ``body`` is materialized to a table
    named ``name`` once up front (permanently or as a session-scoped
    table, depending on how the package was assembled; if no materializer
    is active the body is left inline and the ratios then have no
    statistical effect). Each pass with ``ratio < 1.0`` Bernoulli-samples
    that table into a TEMP table and reads the sample; ``ratio == 1.0``
    reads the full table.
  * a bare table/view name — the existing table is sampled directly into
    a TEMP table for ``ratio < 1.0`` (no up-front materialization, so a
    read-only connection is enough) and read in full for ``ratio == 1.0``.
  * anything else — used as-is, with the ratios having no statistical
    effect (every pass sees the full data).

Sample tables are always created as TEMP tables, so a sampling pass adds
no permanent state and never needs write access beyond what materializing
a CTE body already requires. An existing table named as ``prefix`` is
never modified; only the per-ratio sample tables are created.

Progress is reported live as the sweep runs. For each pass a START line
and an END line are printed, and in between a heartbeat line is printed
roughly every 15 seconds giving how many queries are done and remaining
in the pass, the average time per query so far, an estimate of how many
more queries will finish in the next 15 seconds, and the estimated time
left to finish the pass. Every query also appends a structured
``progress`` event to the timing log.
"""
from __future__ import annotations

import re
import time

from . import _materialize
from . import _progress


# Upper-bound ratio used when the caller does not pass ``sample_ratio``
# to ``con.loop(...)``. ``1.0`` means the final pass runs over the full
# table.
DEFAULT_SAMPLE_RATIO = 1.0

# Cheap preview ratio run first whenever ``sample_ratio`` exceeds it.
_PREVIEW_RATIO = 0.1

# Parts within a chunk are fused with this fixed set operator.
_SEPARATOR = "\nUNION ALL\n"

# A single ``WITH name AS ( body )`` prefix; a bare identifier; and a
# schema-qualified identifier (which is rejected).
_PREFIX_CTE_RE = re.compile(
    r"^\s*WITH\s+(\w+)\s+AS\s*\(\s*([\s\S]*)\s*\)\s*$",
    re.IGNORECASE,
)
_IDENT_RE = re.compile(r"^[A-Za-z_]\w*$")
_QUALIFIED_IDENT_RE = re.compile(r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)+$")


def _ratios_for(sample_ratio):
    """Derive the increasing list of ratios to stream for the agent's
    requested ``sample_ratio``.

      * ``sample_ratio <= 0.1`` — only ``[sample_ratio]``.
      * ``sample_ratio  > 0.1`` — ``[0.1, sample_ratio]``.
    """
    if sample_ratio <= _PREVIEW_RATIO:
        return [sample_ratio]
    return [_PREVIEW_RATIO, sample_ratio]


def _ratio_suffix(ratio):
    """SQL-identifier-safe suffix for a sampling ratio (0.1 -> '0_1')."""
    return f"{ratio:g}".replace(".", "_").replace("-", "_")


def _table_exists(conn, name):
    """True if a table or view named ``name`` exists in the connection."""
    n = conn.execute(
        "SELECT count(*) FROM ("
        "  SELECT table_name AS nm FROM duckdb_tables() "
        "  UNION ALL SELECT view_name FROM duckdb_views()"
        ") WHERE nm = ?",
        [name],
    ).fetchone()[0]
    return n > 0


def _resolve_source(conn, prefix, logger=None):
    """Resolve where the sweep reads from.

    Returns ``(name, full_eff)``:
      * ``name`` — the table to Bernoulli-sample for ``ratio < 1.0``
        passes, or ``None`` when sampling is not possible (every pass then
        reads the full data via ``full_eff``).
      * ``full_eff`` — the prefix text to prepend for a full
        (``ratio >= 1.0``) pass; ``""`` when the data is a standalone
        table the template already names.

    A ``WITH name AS (...)`` prefix is materialized once up front; a bare
    table name is used directly with no materialization (so a read-only
    connection is enough); any other prefix is passed through unchanged.
    """
    text = prefix.strip() if prefix else ""
    m = _PREFIX_CTE_RE.match(prefix) if prefix else None

    if m:
        name = m.group(1)
        # Materialize the CTE body once. An empty effective prefix means a
        # real table named ``name`` now exists and can be sampled; a
        # non-empty one means the body was left inline (nothing to sample).
        with _materialize.materialize_prefix(conn, prefix, 1.0, logger=logger) as full_eff:
            pass
        return (name if full_eff == "" else None), full_eff

    if _IDENT_RE.match(text):
        name = text
        if not _table_exists(conn, name):
            raise ValueError(
                f"duckloop: prefix {name!r} looks like a table name but no "
                f"table or view of that name exists in this connection. Pass "
                f"an existing table name, or a 'WITH {name} AS (...)' CTE."
            )
        # Existing table — sample it directly; no materialization needed.
        return name, ""

    if _QUALIFIED_IDENT_RE.match(text):
        raise ValueError(
            f"duckloop: schema-qualified table prefix {text!r} is not "
            f"supported; use an unqualified table name or a "
            f"'WITH ... AS (...)' CTE."
        )

    # Neither a CTE nor a table name: inline it; sampling not possible.
    return None, prefix


def _temp_sample(conn, name, ratio, logger=None):
    """Bernoulli-sample ``name`` into a TEMP table and return the prefix
    that makes the template read the sample instead of the full table."""
    sample_name = f"{name}_{_ratio_suffix(ratio)}"
    if logger is not None:
        logger.event("materialize_start", ratio=ratio, kind="sample", table=sample_name)
    conn.execute(
        f"CREATE OR REPLACE TEMP TABLE {sample_name} AS "
        f"SELECT * FROM {name} USING SAMPLE {ratio * 100:g} PERCENT (bernoulli)"
    )
    if logger is not None:
        logger.event("materialize_end", ratio=ratio, kind="sample", table=sample_name)
    return f"WITH {name} AS (SELECT * FROM {sample_name})"


def _run_pass(conn, eff_prefix, chunks, sql_params, ratio, pass_index,
              logger, reporter):
    """Stream one sampling pass: run every chunk over ``eff_prefix``,
    yielding ``(ratio, df)`` per chunk and reporting progress. Bracketed
    by a pass-start / pass-end report (the latter in a ``finally`` so it
    still fires on break-out / GeneratorExit)."""
    reporter.begin_pass(pass_index, ratio, len(chunks))
    try:
        for i, chunk in enumerate(chunks):
            if logger is not None:
                logger.event("batch_start", ratio=ratio, batch_index=i, n_parts=len(chunk))
            sql = eff_prefix + _SEPARATOR.join(chunk)
            t0 = time.perf_counter()
            df = conn.execute(sql, sql_params).df()
            dur = time.perf_counter() - t0
            if logger is not None:
                logger.event("batch_end", ratio=ratio, batch_index=i, n_parts=len(chunk))
            reporter.record_query(dur)
            reporter.print_payload((ratio, df))
            yield ratio, df
    finally:
        reporter.end_pass()


def run_passes(conn, prefix, chunks, sql_params, logger=None,
               sample_ratio=DEFAULT_SAMPLE_RATIO):
    ratios = _ratios_for(sample_ratio)

    def gen():
        # loop_start / loop_end bracket the streamed execution; loop_end
        # lives in a ``finally`` so it still fires if the generator is
        # exhausted OR closed / broken out of mid-stream (GeneratorExit).
        # The background heartbeat thread is started/stopped in the same
        # bracket.
        if logger is not None:
            logger.event("loop_start")
        reporter = _progress.ProgressReporter(total_passes=len(ratios), logger=logger)
        reporter.start()
        try:
            # Resolve the source once (materializing a CTE body if needed),
            # then sample it per pass into a TEMP table.
            name, full_eff = _resolve_source(conn, prefix, logger=logger)
            for pass_index, ratio in enumerate(ratios, start=1):
                if name is not None and ratio < 1.0:
                    eff = _temp_sample(conn, name, ratio, logger=logger)
                else:
                    eff = full_eff
                yield from _run_pass(
                    conn, eff, chunks, sql_params, ratio,
                    pass_index, logger, reporter,
                )
        finally:
            reporter.close()
            if logger is not None:
                logger.event("loop_end")

    return gen()
