"""``duckdb``, transparently redirected onto an up-front *sample* database.

This variant is a **drop-in replacement for the ``duckdb`` module**: everything
duckdb exports is re-exported here, and ``connect(...)`` returns a connection
that behaves exactly like a duckdb connection — same methods, same
``read_only`` / config kwargs — EXCEPT that it is silently backed by a
pre-built stratified *sample* of the database the caller named. So every query
the caller runs (``execute``, ``sql``, ``fetchall``, ``table``, …) runs on the
sample. The one and only code path that touches the FULL data is the
``con.loop(...)`` sweep helper's trimmed ``top_k`` / ``top_p`` confirmation
pass (see ``_sample.run_passes``).

The redirection is deliberately invisible: the caller opens ``db.duckdb`` and
gets a connection to ``db.sample.duckdb`` without being told. The harness ships
a ``sitecustomize`` shim so even a bare ``import duckdb`` resolves to this
module; the caller therefore cannot reach the full data except through
``loop``.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb as _duckdb

# duckloop MUST capture the genuine duckdb. If ``duckdb`` already resolves to
# THIS wrapper (e.g. a sitecustomize shim rebound ``sys.modules['duckdb']``
# before duckloop was first imported), a plain ``import duckdb`` would recurse
# onto the wrapper. Fail loudly rather than redirect onto ourselves.
if getattr(_duckdb, "_IS_DUCKLOOP_WRAPPER", False):
    raise ImportError(
        "duckloop: the genuine duckdb module was shadowed before duckloop "
        "imported it. The sitecustomize shim must import duckloop BEFORE it "
        "rebinds sys.modules['duckdb'] to the wrapper."
    )

from duckdb import *  # noqa: F401,F403  re-export the entire genuine duckdb API

from ._render import _render_parts  # noqa: F401
from . import _log, _loop, _sample

# Marker used by the guard above and by the sitecustomize shim to tell this
# wrapper apart from the genuine duckdb module.
_IS_DUCKLOOP_WRAPPER = True


class LoopConnection:
    """Wrapper around a ``duckdb.DuckDBPyConnection`` that is backed by the
    sample database. Forwards every attribute to the underlying connection, so
    it is indistinguishable from a plain duckdb connection — except:

    * ``execute`` runs the query on the sample first, shows the result + timing
      + a full-data estimate, then asks whether to proceed on the full data
      (returns the sample rows on decline); and
    * ``loop`` runs the sweep over the sample with the same interactive pauses,
      re-running the selected queries over the full data when the caller agrees.

    The original (full-data) path and the connection settings are retained so
    those full-data passes can open the full database on demand.
    """

    def __init__(self, conn, *, original_path=None, large_path=None,
                 memory_limit=None, threads=None):
        # Bypass __setattr__/__getattr__ forwarding for our own real fields.
        object.__setattr__(self, "_conn", conn)
        object.__setattr__(self, "_original_path", original_path)
        object.__setattr__(self, "_large_path", large_path)
        object.__setattr__(self, "_memory_limit", memory_limit)
        object.__setattr__(self, "_threads", threads)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(self._conn, name, value)

    def __enter__(self):
        self._conn.__enter__()
        return self

    def __exit__(self, exc_type, exc, tb):
        return self._conn.__exit__(exc_type, exc, tb)

    def __repr__(self) -> str:
        return f"LoopConnection({self._conn!r})"

    def execute(self, query, parameters=None):
        """Run one query on the sample, show its result + timing + a full-data
        estimate, then ask whether to run it on the full data. Returns the
        sample rows on decline (or for a non-interactive stdin), the full-data
        rows on approval. See ``_sample.run_exec`` for the contract. The return
        value supports ``.df()`` / ``.fetchall()`` / ``.fetchone()`` like a
        duckdb cursor."""
        return _sample.run_exec(
            self._conn, query, parameters,
            original_path=self._original_path,
            large_path=self._large_path,
            threads=self._threads,
            memory_limit=self._memory_limit,
            logger=_log.start_loop(),
        )

    def loop(self, *args, **kwargs):
        """Execute a templated sweep. See the docstring on the base
        ``LoopConnection.loop`` and ``duckloop_readme.md`` for the contract.

        The sweep runs over the sample this connection is backed by; when
        ``top_k`` / ``top_p`` are given, the surviving queries are re-run over
        the full data (opened on demand from the original path)."""
        return _loop.loop(self, *args, **kwargs)


def connect(
    *args: Any,
    memory_limit: str | None = None,
    threads: int | None = None,
    **kwargs: Any,
) -> LoopConnection:
    """Open a DuckDB database and return a ``LoopConnection`` backed by its
    up-front sample.

    The caller's database path (positional or ``database=``) is rewritten to
    its ``.sample`` sibling; other arguments (``config`` …) are forwarded
    unchanged. The sample is ALWAYS opened ``read_only=True`` regardless of the
    mode the caller asked for: the wrap contract only ever reads the sample (the
    full / larger-sample tiers are already read-only, see ``_open_full_connection``),
    and a read-write open would take a write-lock + ``.wal`` next to the sample
    file — which lives outside the agent's writable ``work/`` dir, so the codex
    write-sandbox blocks it and the wrapper cannot open the sample at all. A
    read-only open needs no write to the file or its directory. An in-memory /
    pathless connection is opened as-is (no sample to redirect to, writable
    in-process scratch).
    """
    # Identify the caller's database path without disturbing the rest of the
    # duckdb.connect argument list.
    if "database" in kwargs:
        database = kwargs.pop("database")
        rest_args = args
    elif args:
        database = args[0]
        rest_args = args[1:]
    else:
        database = None
        rest_args = args

    original_path = None
    large_path = None
    target = database
    if database not in (None, "", ":memory:"):
        original_path = str(Path(database))
        target = str(_sample.sample_db_path(database))
        # sf>=100 two-sample layout: a larger sample sits between this (small)
        # sample and the full data, switching con.execute / con.loop to 3 tiers.
        lp = _sample.large_sample_db_path()
        if lp is not None:
            large_path = str(lp)

    if target is None:
        conn = _duckdb.connect(*rest_args, **kwargs)
    else:
        # Force the sample connection read-only (drop any caller-supplied mode):
        # the sample is only ever read, and a read-write open would need to write
        # a lock/.wal beside the sample file, which sits outside work/ and the
        # codex write-sandbox forbids — the very failure this avoids.
        kwargs.pop("read_only", None)
        conn = _duckdb.connect(target, *rest_args, read_only=True, **kwargs)

    if memory_limit is not None:
        conn.execute(f"PRAGMA memory_limit='{memory_limit}'")
    if threads is not None:
        conn.execute(f"PRAGMA threads={int(threads)}")
    # Forbid disk spilling on the sample connection: a query that would spill to
    # disk on the (small) sample is disallowed — it fails fast instead of writing
    # temp files (duckloop catches it and reports it is not allowed).
    try:
        conn.execute("SET max_temp_directory_size='0B'")
    except Exception:
        pass
    # DuckDB's own progress bar is just noise under our TTY; keep it off. duckloop
    # re-enables it only around long full-data statements (see _sample).
    _sample._set_progress_bar(conn, False)
    return LoopConnection(
        conn, original_path=original_path, large_path=large_path,
        memory_limit=memory_limit, threads=threads,
    )
