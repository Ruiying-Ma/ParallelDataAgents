"""``psycopg``, transparently redirected onto up-front *sample* databases.

pgloop (PostgreSQL port of duckloop's wrap_pool_pertable). The harness puts this
package on ``PYTHONPATH`` and its ``sitecustomize`` rebinds
``sys.modules['psycopg']`` to it, so the agent's ``import psycopg`` gets:

* ``psycopg.connect(...)`` -> a ``LoopConnection`` on the small sample S1
  (whatever database the caller names; that name is only used for display),
  with the caller's ``memory_limit`` / ``threads`` budget (defaults: 80% of RAM
  / all cores, DuckDB's defaults);
* ``conn.execute(q, params)`` and ``conn.cursor().execute(q, params)`` -> the
  interactive small -> larger -> full flow (``_exec.run_exec``);
* ``conn.loop(template, ...)`` -> the templated sweep (``_passes.run_passes``).

Everything else is the genuine psycopg API (module attributes, errors, ``sql``,
connection attributes are forwarded). Without the tier env vars
(``DUCKLOOP_PG_SMALL`` ...) ``connect`` is the genuine ``psycopg.connect``.
"""
from __future__ import annotations

from typing import Any

import psycopg as _psycopg

# pgloop MUST capture the genuine psycopg. If ``psycopg`` already resolves to
# THIS wrapper (the shim rebound it before pgloop was first imported), a plain
# ``import psycopg`` would recurse onto the wrapper. Fail loudly instead.
if getattr(_psycopg, "_IS_PGLOOP_WRAPPER", False):
    raise ImportError(
        "pgloop: the genuine psycopg module was shadowed before pgloop imported "
        "it. The sitecustomize shim must import pgloop BEFORE it rebinds "
        "sys.modules['psycopg'] to the wrapper.")

from psycopg import errors, sql, rows  # noqa: F401,E402  re-exported submodules
from psycopg import (  # noqa: F401,E402  common names, re-exported explicitly
    Error, Warning, InterfaceError, DatabaseError, DataError, OperationalError,
    IntegrityError, InternalError, ProgrammingError, NotSupportedError,
    Connection, Cursor, ClientCursor, ServerCursor, Column, Notify, Rollback,
    Transaction, IsolationLevel, Pipeline, AsyncConnection, AsyncCursor,
    AsyncClientCursor, AsyncServerCursor, AsyncTransaction, AsyncPipeline,
    BaseConnection, Capabilities, ConnectionInfo, Copy, AsyncCopy,
    apilevel, paramstyle, threadsafety, pq, types, adapters, adapt, conninfo,
    __version__,
)

from ._render import _render_parts  # noqa: F401,E402
from . import _conn, _exec, _log, _loop, _scratch  # noqa: E402

# Marker used by the guard above and by the sitecustomize shim.
_IS_PGLOOP_WRAPPER = True


def __getattr__(name):
    """Forward any other module attribute to the genuine psycopg."""
    return getattr(_psycopg, name)


class LoopCursor:
    """A psycopg-cursor-like object whose ``execute`` runs the interactive
    sample flow (like ``LoopConnection.execute``); the fetch methods /
    ``description`` / ``rowcount`` read the result it returned."""

    def __init__(self, lc):
        object.__setattr__(self, "_lc", lc)
        object.__setattr__(self, "_res", None)
        object.__setattr__(self, "closed", False)

    def execute(self, query, params=None, **_kw):
        object.__setattr__(self, "_res", self._lc.execute(query, params))
        return self

    def _r(self):
        if self._res is None:
            raise _psycopg.ProgrammingError("no result available: call execute() first")
        return self._res

    def fetchone(self):
        return self._r().fetchone()

    def fetchmany(self, size=1):
        return self._r().fetchmany(size)

    def fetchall(self):
        return self._r().fetchall()

    def df(self):
        return self._r().df()

    @property
    def description(self):
        return None if self._res is None else self._res.description

    @property
    def rowcount(self):
        return -1 if self._res is None else self._res.rowcount

    def __iter__(self):
        return iter(self._r())

    def close(self):
        object.__setattr__(self, "closed", True)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False

    def __getattr__(self, name):
        raise AttributeError(
            f"pgloop cursor has no attribute {name!r} (supported: execute, "
            f"fetchone, fetchmany, fetchall, df, description, rowcount, close)")


class LoopConnection:
    """Wrapper around a psycopg ``Connection`` on the small sample S1.
    Forwards every attribute to it, except ``execute`` / ``cursor`` (the
    interactive sample flow) and ``loop`` (the templated sweep)."""

    def __init__(self, conn, *, display, tiers, mem_bytes, threads):
        object.__setattr__(self, "_conn", conn)
        object.__setattr__(self, "_display", display)
        object.__setattr__(self, "_tiers", tiers)
        object.__setattr__(self, "_mem", mem_bytes)
        object.__setattr__(self, "_threads", threads)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(self._conn, name, value)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def __repr__(self) -> str:
        return f"LoopConnection({self._display!r})"

    def close(self):
        self._conn.close()

    def execute(self, query, params=None, **_kw):
        """Run one query on the samples, show its result + timing + the next
        tier's estimate, then ask whether to escalate. Returns a cursor-like
        result (``.fetchall()`` / ``.fetchone()`` / ``.df()`` /
        ``.description``)."""
        return _exec.run_exec(self, query, params, logger=_log.start_loop())

    def cursor(self, *args, **kwargs):
        return LoopCursor(self)

    def loop(self, *args, **kwargs):
        """Execute a templated sweep (see the README)."""
        return _loop.loop(self, *args, **kwargs)


def _display_name(conninfo, kwargs):
    name = kwargs.get("dbname")
    if not name and conninfo:
        try:
            name = _psycopg.conninfo.conninfo_to_dict(conninfo).get("dbname")
        except Exception:
            name = None
    return name or "database"


def connect(conninfo: str = "", *, memory_limit=None, threads=None, **kwargs):
    """Open a ``LoopConnection`` on the small sample (S1). The database named
    by the caller is only used for display; every connection setting comes from
    the harness environment. ``memory_limit`` (e.g. ``"8GB"``) and ``threads``
    budget this connection's queries (defaults: 80% of RAM / all cores)."""
    tiers = _conn.tiers()
    if not tiers["small"]:
        return _psycopg.connect(conninfo, **kwargs)
    mem = _conn.parse_mem(memory_limit) or _conn.default_mem_bytes()
    thr = int(threads) if threads else _conn.default_threads()
    conn = _conn.connect_tier(tiers["small"][0], mem, thr)
    _scratch.sweep_orphans(conn)
    return LoopConnection(conn, display=_display_name(conninfo, kwargs),
                          tiers=tiers, mem_bytes=mem, threads=thr)
