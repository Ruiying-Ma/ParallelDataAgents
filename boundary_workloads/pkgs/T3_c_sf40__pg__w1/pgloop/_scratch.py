"""Per-call scratch schema for a pooled con.loop prefix (PostgreSQL).

Replaces duckloop's per-call ``ATTACH ':memory:'`` catalog. PostgreSQL cannot
query across databases, so the scratch lives INSIDE the tier database being
looped over, as a schema ``duckloop_scratch_<backend pid>_<uuid>`` created on the
call's control connection. Its tables are UNLOGGED (no WAL) and are visible to
every worker connection of the pool (TEMP tables would be session-private).

Each table is built as ``CREATE UNLOGGED TABLE .. AS <q> WITH NO DATA`` followed
by ``INSERT INTO .. <q>``: a plain ``CREATE TABLE AS`` writes through a 16 MB
recycling buffer (the table ends up on disk), while ``INSERT .. SELECT`` goes
through shared_buffers, so a prefix that fits stays in memory. Every table is
``ANALYZE``d (PostgreSQL does not gather statistics for a freshly built table).

The TERMINAL CTE is sub-sampled WHILE it is materialized
(``ORDER BY random() LIMIT n``): its body is computed once and only n rows are
written. Earlier CTEs are materialized in full (the terminal reads them).

Lifetime: the schema is an ordinary catalog object -- it persists across
connections and scripts until dropped. Every call drops its own schema in a
``finally``; a schema left behind by a killed process (no ``finally``) is
removed by ``sweep_orphans`` once its creating backend is gone.
"""
from __future__ import annotations

import contextlib
import re
import time
import uuid

from psycopg import sql as _psql

from . import _sql
from ._ui import _fmt_dur

SCHEMA_PREFIX = "duckloop_scratch_"
_SCHEMA_RE = re.compile(r"^duckloop_scratch_(\d+)_[0-9a-f]+$")
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
_QUALIFIED_IDENT_RE = re.compile(r"^[A-Za-z_][\w$]*\.[A-Za-z_][\w$]*$")


def create(conn):
    """Create this call's scratch schema on ``conn`` and return its name."""
    name = f"{SCHEMA_PREFIX}{conn.info.backend_pid}_{uuid.uuid4().hex[:12]}"
    conn.execute(_psql.SQL("CREATE SCHEMA {}").format(_psql.Identifier(name)))
    return name


def drop(conn, schema):
    """Drop a scratch schema and everything in it (best-effort)."""
    if conn is None or not schema:
        return
    with contextlib.suppress(Exception):
        conn.execute(_psql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(
            _psql.Identifier(schema)))


def sweep_orphans(conn):
    """Drop scratch schemas in ``conn``'s database whose creating backend no
    longer exists (left behind by a killed process). A schema whose creator is
    still connected is never touched. Best-effort."""
    try:
        live = {r[0] for r in conn.execute(
            "SELECT pid FROM pg_stat_activity").fetchall()}
        names = [r[0] for r in conn.execute(
            "SELECT nspname FROM pg_namespace WHERE nspname LIKE %s",
            [SCHEMA_PREFIX.replace("_", r"\_") + "%"]).fetchall()]
    except Exception:
        return
    for nm in names:
        m = _SCHEMA_RE.match(nm)
        if m and int(m.group(1)) not in live:
            drop(conn, nm)


def _build(conn, target, query, aliases):
    """``target`` (a qualified name SQL) := ``query``, kept in shared buffers,
    then ANALYZEd."""
    cols = ""
    if aliases:
        cols = " (" + ", ".join(_sql.qident(a) for a in aliases) + ")"
    conn.execute(f"CREATE UNLOGGED TABLE {target}{cols} AS {query} WITH NO DATA")
    conn.execute(f"INSERT INTO {target} {query}")
    conn.execute(f"ANALYZE {target}")


def materialize(conn, schema, prefix, n_rows, where):
    """Materialize ``prefix`` into ``schema`` on ``conn`` (whose ``search_path``
    is set to the scratch schema first, so later CTE bodies read earlier CTEs by
    bare name); the terminal CTE is sub-sampled to ``n_rows`` (``None`` = keep all
    rows). Returns ``(eff_prefix, mat_dur)``: ``eff_prefix`` is ``""`` (the loop
    queries reference the tables directly). An empty prefix returns
    ``(prefix, 0.0)``; a bare existing table name is referenced as-is; anything
    else raises (duckloop's ``materialize_prefix`` contract)."""
    text = prefix.strip() if prefix else ""
    if not text:
        return prefix, 0.0
    ctes = _sql.parse_ctes(prefix)
    if not ctes:
        _check_table_prefix(conn, text)
        return "", 0.0
    conn.execute(_psql.SQL("SET search_path TO {}, public").format(
        _psql.Identifier(schema)))
    names = ", ".join(n for n, _b, _a, _s in ctes)
    print(f"Materializing prefix as table(s) {names} for the {where} run...",
          flush=True)
    t0 = time.perf_counter()
    last = len(ctes) - 1
    for i, (name, body, aliases, self_ref) in enumerate(ctes):
        target = f"{_sql.qident(schema)}.{_sql.qident(name)}"
        if self_ref:
            query = _sql.cte_select(name, body, aliases, True)
            col_aliases = []
        else:
            query, col_aliases = body, aliases
        if i == last and n_rows is not None:
            # sample while materializing: alias first, then draw n rows
            query = _sql.subsampled(_sql.cte_select(name, body, aliases, self_ref),
                                    n_rows)
            col_aliases = []
        _build(conn, target, query, col_aliases)
    dur = time.perf_counter() - t0
    print(f"\t{_fmt_dur(dur)}", flush=True)
    return "", dur


def _check_table_prefix(conn, text):
    """A non-CTE prefix must be a bare name of an existing table/view."""
    if _IDENT_RE.match(text):
        exists = conn.execute("SELECT to_regclass(%s) IS NOT NULL",
                              [_sql.qident(text)]).fetchone()[0]
        if not exists:
            raise ValueError(
                f"duckloop: prefix {text!r} looks like a table name but no "
                f"table or view of that name exists in this connection. Pass "
                f"an existing table name, or a 'WITH {text} AS (...)' CTE.")
        return
    if _QUALIFIED_IDENT_RE.match(text):
        raise ValueError(
            f"duckloop: schema-qualified table prefix {text!r} is not "
            f"supported; use an unqualified table name or a "
            f"'WITH ... AS (...)' CTE.")
    raise ValueError(
        f"duckloop: prefix is neither a 'WITH name AS (...)' CTE nor an "
        f"existing table name (got: {text[:80]!r}).")
