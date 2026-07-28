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

import json
import re
# Unqualified SQL identifier (no schema qualification).
_IDENT_RE = re.compile(r"^[A-Za-z_]\w*$")
# Schema-qualified identifier (e.g. ``main.orders``) — not supported.
_QUALIFIED_IDENT_RE = re.compile(r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)+$")


def parse_cte_prefix(con, prefix):
    """Return ``(name, body)`` for the TERMINAL CTE of a ``WITH`` prefix, or
    ``None`` if ``prefix`` is not a WITH-CTE.

    Uses DuckDB's own parser (``json_serialize_sql``) rather than a regex, so it
    handles every valid CTE shape an agent may write — the ``MATERIALIZED`` /
    ``NOT MATERIALIZED`` hint, a column list (``base(x, y) AS ...``), leading
    comments, quoted identifiers, a trailing ``;``, and multiple chained CTEs
    (the LAST one is the CTE the per-query templates read). ``body`` is the
    terminal CTE's inner query round-tripped back to SQL. Best-effort: any parse
    failure returns ``None`` (the caller then treats the prefix as a bare table
    name, or errors out)."""
    if not prefix or not prefix.strip():
        return None
    # Complete the prefix into a parseable statement (the trailing SELECT is
    # irrelevant — we only read the CTE map from the AST).
    stmt = prefix.rstrip().rstrip(";") + "\nSELECT 1"
    try:
        ser = con.execute("SELECT json_serialize_sql(?)", [stmt]).fetchone()[0]
        ast = json.loads(ser)
        if ast.get("error"):
            return None
        ctes = ast["statements"][0]["node"].get("cte_map", {}).get("map", [])
        if not ctes:
            return None
        entry = ctes[-1]
        name = entry["key"]
        # The CTE's query subtree is already statement-shaped ({node,
        # named_param_map}); drop it into the same top-level envelope the
        # serializer produced and deserialize it back to SQL text.
        env = json.loads(ser)
        env["statements"] = [entry["value"]["query"]]
        body = con.execute(
            "SELECT json_deserialize_sql(?)", [json.dumps(env)]
        ).fetchone()[0]
    except Exception:
        return None
    return name, body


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
    * ``None`` (an empty prefix).

    For both the CTE and bare-identifier cases the per-query SELECTs
    reference ``name`` directly, so ``eff_prefix`` is ``""``.
    """
    text = prefix.strip() if prefix else ""
    if not text:
        return prefix, None

    parsed = parse_cte_prefix(con, prefix)
    if parsed is not None:
        name, _body = parsed
        # Materialize by re-running the ENTIRE prefix into a temp table named
        # after the terminal CTE. Using the whole prefix (not just the extracted
        # body) keeps a multi-CTE prefix correct: the terminal CTE may reference
        # earlier CTEs, which are only in scope inside the original WITH clause.
        stmt = prefix.rstrip().rstrip(";")
        con.execute(
            f'CREATE OR REPLACE TEMP TABLE "{name}" AS '
            f'({stmt}\nSELECT * FROM "{name}")'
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

    # Non-empty, but neither a parseable WITH-CTE nor an existing table name:
    # fail loud rather than silently passing it through (a silent passthrough
    # skips up-front materialization and reports/estimates its time as 0).
    raise ValueError(
        f"duckloop: prefix is neither a 'WITH name AS (...)' CTE nor an "
        f"existing table name (got: {text[:80]!r}). If it is meant to be a "
        f"CTE, make sure it parses as valid SQL."
    )
