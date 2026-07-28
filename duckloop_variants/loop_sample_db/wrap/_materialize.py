"""Materialize the loop's ``prefix`` as a TEMP table (the *materialization*
lever), on whichever connection it is handed.

``prefix`` names the data the per-query SELECTs loop over. It may be:

* a single ``WITH name AS ( body )`` CTE — ``body`` is materialized once
  as a TEMP table ``name`` so the per-query SELECTs read a table instead
  of re-evaluating an expensive body on every query; or
* the name of a table or view that already exists (a bare identifier,
  e.g. ``orders``) — used directly, no TEMP copy needed; or
* anything else — passed through unchanged.
"""
from __future__ import annotations

import re

# Accepts the optional ``MATERIALIZED`` / ``NOT MATERIALIZED`` DuckDB CTE hint
# between ``AS`` and ``(`` (agents often add it); it is captured and dropped,
# since the body is materialized as a temp table regardless. Kept in sync with
# ``_sample.py``'s copy.
_PREFIX_CTE_RE = re.compile(
    r"^\s*WITH\s+(\w+)\s+AS\s*(?:(?:NOT\s+)?MATERIALIZED\s*)?\(\s*([\s\S]*)\s*\)\s*$",
    re.IGNORECASE,
)
# Unqualified SQL identifier (no schema qualification).
_IDENT_RE = re.compile(r"^[A-Za-z_]\w*$")
# Schema-qualified identifier (e.g. ``main.orders``) — not supported.
_QUALIFIED_IDENT_RE = re.compile(r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)+$")


def _table_exists(con, name):
    """True if a table or view named ``name`` exists in the connection."""
    n = con.execute(
        "SELECT count(*) FROM ("
        "  SELECT table_name AS nm FROM duckdb_tables() "
        "  UNION ALL SELECT view_name FROM duckdb_views()"
        ") WHERE nm = ?",
        [name],
    ).fetchone()[0]
    return n > 0


def materialize_prefix(con, prefix):
    """Materialize ``prefix`` on ``con``; return ``(eff_prefix, table_name)``.

    ``eff_prefix`` is the SQL text to prepend before each rendered query.
    ``table_name`` is one of:

    * the temp table that was built (a CTE prefix);
    * the existing table referenced (a bare-identifier prefix); or
    * ``None`` (a passthrough prefix).

    For both the CTE and bare-identifier cases the per-query SELECTs
    reference ``name`` directly, so ``eff_prefix`` is ``""``.
    """
    text = prefix.strip() if prefix else ""
    if not text:
        return prefix, None

    m = _PREFIX_CTE_RE.match(prefix)
    if m:
        name, body = m.group(1), m.group(2).strip()
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE {name} AS SELECT * FROM (\n{body}\n)"
        )
        return "", name

    if _IDENT_RE.match(text):
        name = text
        if not _table_exists(con, name):
            raise ValueError(
                f"duckloop: prefix {name!r} looks like a table name but no "
                f"table or view of that name exists in this connection. Pass "
                f"an existing table name, or a 'WITH {name} AS (...)' CTE."
            )
        # Already a table — reference it directly; nothing to materialize.
        return "", name

    if _QUALIFIED_IDENT_RE.match(text):
        raise ValueError(
            f"duckloop: schema-qualified table prefix {text!r} is not "
            f"supported; use an unqualified table name or a "
            f"'WITH ... AS (...)' CTE."
        )

    # Neither a CTE nor a table name: inline it unchanged.
    return prefix, None
