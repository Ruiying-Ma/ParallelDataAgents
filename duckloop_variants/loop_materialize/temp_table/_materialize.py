"""Materialize the loop's data as TEMP tables and sample it.

``prefix`` names the data the per-query SELECTs loop over. It may be:

* a single ``WITH name AS ( body )`` CTE — ``body`` is materialized as a
  TEMP table ``name``; or
* the name of a table or view that already exists in the connection
  (unqualified identifier, e.g. ``orders``) — used as-is, never
  overwritten.

The per-query SELECTs read the materialized / named table instead of
re-evaluating an expensive body on every query, and ``ratio`` selects
how much of it they see:

  * ``ratio == 1.0`` (full) — the full table is used. For a CTE it is
    built with ``CREATE OR REPLACE TEMP TABLE name``; for an existing
    table it is referenced directly (nothing is created). The per-query
    SELECTs reference ``name`` directly, so the yielded effective prefix
    is ``""``.
  * ``ratio < 1.0`` (sample) — a *separate* table ``name_<ratio>`` is
    created by Bernoulli-sampling the full table (for a CTE the full
    table is built first if absent; an existing table is sampled in
    place). The yielded effective prefix is a CTE alias
    ``WITH name AS (SELECT * FROM name_<ratio>)`` so unchanged templates
    that say ``FROM name`` transparently read the sample.

Materialized/sample tables are NOT dropped when the loop returns —
duckdb TEMP tables live for the lifetime of the connection and auto-drop
when it closes, so they remain usable across multiple ``loop()`` calls
on the same connection. An existing table named as ``prefix`` is never
modified; only the ``name_<ratio>`` sample tables are created.

If ``prefix`` is a bare identifier but no table/view of that name
exists, a clear error is raised. If ``prefix`` is empty or neither a
single CTE nor a table name, materialization is skipped and the prefix
is yielded unchanged.
"""
from __future__ import annotations

from contextlib import contextmanager
import re


_PREFIX_CTE_RE = re.compile(
    r"^\s*WITH\s+(\w+)\s+AS\s*\(\s*([\s\S]*)\s*\)\s*$",
    re.IGNORECASE,
)
# Unqualified SQL identifier (no schema qualification).
_IDENT_RE = re.compile(r"^[A-Za-z_]\w*$")
# Schema-qualified identifier (e.g. ``main.orders``) — not supported.
_QUALIFIED_IDENT_RE = re.compile(r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)+$")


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


@contextmanager
def materialize_prefix(conn, prefix, ratio=1.0, logger=None):
    kind = "full" if ratio >= 1.0 else "sample"
    text = prefix.strip() if prefix else ""
    m = _PREFIX_CTE_RE.match(prefix) if prefix else None

    if m:
        # ---- CTE prefix: materialize the body, then sample that. ----
        name, body = m.group(1), m.group(2).strip()
        if logger is not None:
            logger.event("materialize_start", ratio=ratio, kind=kind, table=name)
        if ratio >= 1.0:
            conn.execute(
                f"CREATE OR REPLACE TEMP TABLE {name} AS "
                f"SELECT * FROM (\n{body}\n)"
            )
            eff, materialized = "", name
        else:
            conn.execute(
                f"CREATE TEMP TABLE IF NOT EXISTS {name} AS "
                f"SELECT * FROM (\n{body}\n)"
            )
            sample_name = f"{name}_{_ratio_suffix(ratio)}"
            conn.execute(
                f"CREATE OR REPLACE TEMP TABLE {sample_name} AS "
                f"SELECT * FROM {name} USING SAMPLE {ratio * 100:g} PERCENT (bernoulli)"
            )
            eff, materialized = f"WITH {name} AS (SELECT * FROM {sample_name})", sample_name
        if logger is not None:
            logger.event("materialize_end", ratio=ratio, kind=kind, table=materialized)
        yield eff
        return

    if _IDENT_RE.match(text):
        # ---- table-name prefix: sample an existing table in place. ----
        name = text
        if not _table_exists(conn, name):
            raise ValueError(
                f"duckloop: prefix {name!r} looks like a table name but no "
                f"table or view of that name exists in this connection. Pass "
                f"an existing table name, or a 'WITH {name} AS (...)' CTE."
            )
        if logger is not None:
            logger.event("materialize_start", ratio=ratio, kind=kind, table=name)
        if ratio >= 1.0:
            # The table already exists — reference it directly; create nothing.
            eff, materialized = "", name
        else:
            # Sample the existing table into a separate table; never touch
            # the base table itself.
            sample_name = f"{name}_{_ratio_suffix(ratio)}"
            conn.execute(
                f"CREATE OR REPLACE TEMP TABLE {sample_name} AS "
                f"SELECT * FROM {name} USING SAMPLE {ratio * 100:g} PERCENT (bernoulli)"
            )
            eff, materialized = f"WITH {name} AS (SELECT * FROM {sample_name})", sample_name
        if logger is not None:
            logger.event("materialize_end", ratio=ratio, kind=kind, table=materialized)
        yield eff
        return

    if _QUALIFIED_IDENT_RE.match(text):
        raise ValueError(
            f"duckloop: schema-qualified table prefix {text!r} is not "
            f"supported; use an unqualified table name or a "
            f"'WITH ... AS (...)' CTE."
        )

    # ---- passthrough: not a CTE and not a table name. ----
    if logger is not None:
        logger.event("materialize_start", ratio=ratio, kind=kind, materialized=False)
        logger.event("materialize_end", ratio=ratio, kind=kind, materialized=False)
    yield prefix
