"""Build a stratified sample of a whole DuckDB database, up front.

This should not be used by agents in the middle of a loop; it is a
one-time setup step, run ONCE before the agent starts (it is not part
of ``con.loop(...)``). Given an original database file (default
``db.duckdb``) it produces a sibling sample database
``<stem>.sample<suffix>`` (e.g. ``db.duckdb`` -> ``db.sample.duckdb``)
holding a *stratified* per-table sample of every table in the
original's ``main`` schema.

Stratified sampling — each table is sampled independently, so every table
(stratum) keeps its own representation regardless of how large the others
are. For a table of ``n`` rows, given ``min_rows``, ``max_rows`` and
``sample_ratio``:

  1. ``n <= min_rows``            — copy the table whole (no sampling); a
                                    tiny table stays intact.
  2. ``n * sample_ratio < max_rows`` — Bernoulli-sample at ``sample_ratio``
                                    (~``n * sample_ratio`` rows).
  3. ``n * sample_ratio >= max_rows`` — reservoir-sample exactly
                                    ``max_rows`` rows (the ratio would draw
                                    too many, so cap it).

The build writes only the sampled tables into the sample database.
"""
from __future__ import annotations

import argparse
import os
import time
from pathlib import Path

import duckdb

# ``_log`` is copied into the assembled ``duckloop`` package alongside this
# module, so the relative import resolves there. When this file is run as a
# loose script (no package), logging is simply disabled.
try:
    from . import _log
except Exception:  # pragma: no cover - only when run as a loose script
    _log = None


# The suffix inserted before the file extension to name the sample db.
_SAMPLE_MARKER = ".sample"


def sample_db_path(original_db):
    """Derive the sample database path for ``original_db``.

    ``db.duckdb`` -> ``db.sample.duckdb``; ``/data/foo.db`` ->
    ``/data/foo.sample.db``. If ``original_db`` already carries the
    ``.sample`` marker it is returned unchanged (it is already a sample).
    """
    p = Path(original_db)
    if p.stem.endswith(_SAMPLE_MARKER):
        return p
    return p.with_name(p.stem + _SAMPLE_MARKER + p.suffix)


def _list_tables(con, db_alias):
    """Base-table names in ``db_alias``'s ``main`` schema (no views)."""
    rows = con.execute(
        "SELECT table_name FROM duckdb_tables() "
        "WHERE database_name = ? AND schema_name = 'main' "
        "ORDER BY table_name",
        [db_alias],
    ).fetchall()
    return [r[0] for r in rows]


def _sample_one_table(con, table, n, min_rows, max_rows, sample_ratio):
    """Create ``main.<table>`` in the sample db from ``_dl_orig.main.<table>``
    following the three-way stratified rule. Returns the sampling ``mode``
    (``"copy"`` | ``"ratio"`` | ``"max"``)."""
    src = f'_dl_orig.main."{table}"'
    dst = f'main."{table}"'
    if n <= min_rows:
        con.execute(f"CREATE TABLE {dst} AS SELECT * FROM {src}")
        return "copy"
    if n * sample_ratio < max_rows:
        pct = sample_ratio * 100
        con.execute(
            f"CREATE TABLE {dst} AS SELECT * FROM {src} "
            f"USING SAMPLE {pct:g} PERCENT (bernoulli)"
        )
        return "ratio"
    con.execute(
        f"CREATE TABLE {dst} AS SELECT * FROM {src} "
        f"USING SAMPLE {int(max_rows)} ROWS"
    )
    return "max"


def build_sample_db(
    original_db="db.duckdb",
    *,
    min_rows,
    max_rows,
    sample_ratio,
    sample_db=None,
    logger=None,
):
    """Build a stratified sample database of ``original_db`` and return the
    sample database path (as a string).

    Parameters
    ----------
    original_db : str
        Path to the original DuckDB database file.
    min_rows : int
        Tables with ``<= min_rows`` rows are copied whole (no sampling).
    max_rows : int
        Upper bound on the sampled row count of any one table; a table
        whose ``n * sample_ratio`` would exceed this is capped to exactly
        ``max_rows`` rows.
    sample_ratio : float
        Bernoulli sampling fraction (``0 < sample_ratio <= 1``) used for
        tables between the ``min_rows`` and ``max_rows`` regimes.
    sample_db : str, optional
        Explicit output path; defaults to the ``<stem>.sample<suffix>``
        sibling of ``original_db``.
    logger : optional
        A ``_log.LoopLog``-like object with an ``event(name, **fields)``
        method. Defaults to a fresh loop log (or no logging if ``_log`` is
        unavailable).
    """
    if not (0 < sample_ratio <= 1):
        raise ValueError(
            f"sample_ratio must be in (0, 1], got {sample_ratio!r}."
        )
    if min_rows < 0 or max_rows <= 0:
        raise ValueError(
            f"min_rows must be >= 0 and max_rows > 0, got "
            f"min_rows={min_rows!r}, max_rows={max_rows!r}."
        )

    original_db = Path(original_db)
    if not original_db.exists():
        raise FileNotFoundError(f"original database not found: {original_db}")

    out = Path(sample_db) if sample_db is not None else sample_db_path(original_db)
    if out.resolve() == original_db.resolve():
        raise ValueError(
            f"refusing to sample {original_db} onto itself ({out}); pass a "
            f"distinct sample_db path."
        )
    # Fresh build: drop any stale sample so table sets never mix.
    if out.exists():
        os.remove(out)

    if logger is None and _log is not None:
        logger = _log.start_loop()

    def ev(name, **fields):
        if logger is not None:
            logger.event(name, **fields)

    ev(
        "materialize_start",
        kind="sample_db",
        original_db=str(original_db),
        sample_db=str(out),
        min_rows=min_rows,
        max_rows=max_rows,
        sample_ratio=sample_ratio,
    )
    t0 = time.perf_counter()

    con = duckdb.connect(str(out))
    try:
        con.execute(f"ATTACH '{original_db}' AS _dl_orig (READ_ONLY)")
        tables = _list_tables(con, "_dl_orig")
        for table in tables:
            n = con.execute(f'SELECT count(*) FROM _dl_orig.main."{table}"').fetchone()[0]
            ev("materialize_start", kind="sample_table", table=table, orig_rows=n)
            mode = _sample_one_table(
                con, table, n, min_rows, max_rows, sample_ratio
            )
            sampled = con.execute(f'SELECT count(*) FROM main."{table}"').fetchone()[0]
            ev(
                "materialize_end",
                kind="sample_table",
                table=table,
                orig_rows=n,
                sampled_rows=sampled,
                mode=mode,
            )

        con.execute("DETACH _dl_orig")
    finally:
        con.close()

    dur = time.perf_counter() - t0
    ev(
        "materialize_end",
        kind="sample_db",
        original_db=str(original_db),
        sample_db=str(out),
        n_tables=len(tables),
        elapsed_s=round(dur, 6),
    )
    return str(out)


def _build_arg_parser():
    p = argparse.ArgumentParser(
        description="Build a stratified sample of a DuckDB database up front."
    )
    p.add_argument(
        "original_db",
        nargs="?",
        default="db.duckdb",
        help="Path to the original database (default: db.duckdb).",
    )
    p.add_argument(
        "--min",
        dest="min_rows",
        type=int,
        required=True,
        help="Tables with <= MIN rows are copied whole (no sampling).",
    )
    p.add_argument(
        "--max",
        dest="max_rows",
        type=int,
        required=True,
        help="Cap on any table's sampled row count.",
    )
    p.add_argument(
        "--sample-ratio",
        dest="sample_ratio",
        type=float,
        required=True,
        help="Bernoulli sampling fraction in (0, 1].",
    )
    p.add_argument(
        "--sample-db",
        dest="sample_db",
        default=None,
        help="Output path (default: <stem>.sample<suffix> next to the original).",
    )
    return p


def main(argv=None):
    args = _build_arg_parser().parse_args(argv)
    out = build_sample_db(
        args.original_db,
        min_rows=args.min_rows,
        max_rows=args.max_rows,
        sample_ratio=args.sample_ratio,
        sample_db=args.sample_db,
    )
    print(out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
