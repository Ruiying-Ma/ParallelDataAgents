"""``psycopg``, transparently redirected onto up-front *sample* databases.

pgloop (PostgreSQL port of duckloop's wrap_pool_pertable). The harness puts this
package on ``PYTHONPATH`` and its ``sitecustomize`` rebinds
``sys.modules['psycopg']`` to it, so the agent's ``import psycopg`` gets:

* ``psycopg.connect(...)`` -> a ``LoopConnection`` on the small sample S1
  (whatever database the caller names; that name is only used for display).
  Its budget is set the usual PostgreSQL way, on the caller's own session:
  ``work_mem`` (memory per sort/hash operation) and
  ``max_parallel_workers_per_gather`` (``options='-c ...'`` at connect,
  ``PGOPTIONS``, or ``SET`` later; default: the server's settings);
* ``conn.execute(q, params)`` and ``conn.cursor().execute(q, params)`` -> the
  interactive small -> larger -> full flow (``_exec.run_exec``); a statement
  made only of ``SET`` / ``RESET`` / ``SHOW`` runs directly on the caller's
  session instead;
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
from . import _conn, _exec, _log, _loop, _scratch, _sql  # noqa: E402
from ._ui import _ExecResult  # noqa: E402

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

    def __init__(self, conn, *, display, tiers):
        object.__setattr__(self, "_conn", conn)
        object.__setattr__(self, "_display", display)
        object.__setattr__(self, "_tiers", tiers)

    def _budget(self):
        """``(work_mem bytes, processes)`` of the caller's session right now."""
        return _conn.session_budget(self._conn)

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
        ``.description``). A ``SET`` / ``RESET`` / ``SHOW`` statement runs
        directly on this session (``SET work_mem`` etc. budget later calls)."""
        if _sql.is_session_setting(query):
            return _ExecResult(_conn.fetch_df(self._conn.execute(query, params)))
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


def connect(conninfo: str = "", **kwargs):
    """Open a ``LoopConnection`` on the small sample (S1), with psycopg's own
    signature (an invalid connection option raises as in psycopg). The database
    named by the caller is only used for display; host / user / password come
    from the harness environment. The caller's libpq ``options`` (e.g.
    ``"-c work_mem=1GB -c max_parallel_workers_per_gather=3"``) are applied to
    its session: they, or a later ``SET``, budget its queries."""
    tiers = _conn.tiers()
    if not tiers["small"]:
        return _psycopg.connect(conninfo, **kwargs)
    params = _psycopg.conninfo.conninfo_to_dict(
        _psycopg.conninfo.make_conninfo(conninfo, **kwargs))
    conn = _conn.connect_agent(tiers["small"][0], params.get("options"))
    _scratch.sweep_orphans(conn)
    return LoopConnection(conn, display=_display_name(conninfo, kwargs),
                          tiers=tiers)
