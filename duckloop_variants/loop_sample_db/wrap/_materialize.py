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


def parse_ctes(con, prefix):
    """Return ``[(name, body, aliases), ...]`` for ALL CTEs of a ``WITH`` prefix,
    in declaration order, or ``None`` if ``prefix`` is not a WITH-CTE.

    Uses DuckDB's own parser (``json_serialize_sql``) rather than a regex, so it
    handles every valid CTE shape an agent may write — the ``MATERIALIZED`` /
    ``NOT MATERIALIZED`` hint, a column-alias list (``base(x, y) AS ...``,
    returned in ``aliases``), leading comments, quoted identifiers, a trailing
    ``;``, and multiple chained CTEs. ``body`` is each CTE's inner query
    round-tripped back to SQL. Best-effort: any parse failure returns ``None``
    (the caller then treats the prefix as a bare table name, or errors out)."""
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
        out = []
        for entry in ctes:
            # The CTE's query subtree is already statement-shaped ({node,
            # named_param_map}); drop it into the same top-level envelope the
            # serializer produced and deserialize it back to SQL text.
            env = json.loads(ser)
            env["statements"] = [entry["value"]["query"]]
            body = con.execute(
                "SELECT json_deserialize_sql(?)", [json.dumps(env)]
            ).fetchone()[0]
            aliases = entry["value"].get("aliases") or []
            out.append((entry["key"], body, aliases))
        return out
    except Exception:
        return None


def parse_cte_prefix(con, prefix):
    """``(name, body)`` for the TERMINAL (last) CTE of a ``WITH`` prefix, or
    ``None``. Thin wrapper over ``parse_ctes``, kept for the plan-cost estimator
    (which costs the terminal CTE's body)."""
    ctes = parse_ctes(con, prefix)
    if not ctes:
        return None
    name, body, _aliases = ctes[-1]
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


def _materialize_one_cte(con, name, body, aliases, kw):
    """Materialize one CTE ``body`` as a ``kw`` (``""`` regular / ``"TEMP "``)
    table ``name``, applying its column ``aliases``. Called in declaration order,
    so earlier CTEs are already tables and a non-recursive body reads them
    directly (each CTE thus computed once, even under a ``MATERIALIZED`` hint). A
    recursive body self-references ``name`` — the bare ``CREATE ... AS (body)``
    fails ("table name does not exist"), so it is retried under ``WITH RECURSIVE``
    with ``name`` in scope."""
    cols = ("(" + ", ".join(f'"{a}"' for a in aliases) + ")") if aliases else ""
    try:
        sel = f'SELECT * FROM ({body}) AS _dl{cols}' if aliases else body
        con.execute(f'CREATE OR REPLACE {kw}TABLE "{name}" AS ({sel})')
    except Exception:
        con.execute(
            f'CREATE OR REPLACE {kw}TABLE "{name}" AS '
            f'(WITH RECURSIVE "{name}"{cols} AS ({body}) SELECT * FROM "{name}")'
        )


def materialize_prefix(con, prefix, *, temp=True):
    """Materialize ``prefix`` on ``con``; return ``(eff_prefix, table_name)``.

    ``eff_prefix`` is the SQL text to prepend before each rendered query.
    ``table_name`` is one of:

    * the terminal CTE's table (a CTE prefix — EVERY CTE in the ``WITH`` clause is
      materialized as its own table, in declaration order, so the per-query
      templates may reference ANY of them, not only the terminal one);
    * the existing table referenced (a bare-identifier prefix); or
    * ``None`` (an empty prefix).

    For both the CTE and bare-identifier cases the per-query SELECTs reference the
    table(s) directly, so ``eff_prefix`` is ``""``. ``temp=True`` (wrap's default)
    builds TEMP tables; ``temp=False`` builds regular tables (wrap_pool, whose
    sibling pool cursors must all see them).
    """
    text = prefix.strip() if prefix else ""
    if not text:
        return prefix, None

    ctes = parse_ctes(con, prefix)
    if ctes is not None:
        kw = "TEMP " if temp else ""
        for name, body, aliases in ctes:
            _materialize_one_cte(con, name, body, aliases, kw)
        return "", ctes[-1][0]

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
