"""``duckdb`` with templated-sweep helpers on top of the standard
connection.

Standard duckdb usage works unchanged via star-import. The wrapper
adds the following methods on the connection:

* ``con.loop(...)`` / ``con.loop_sql(...)`` — render a SQL template
  once per element of a list (or cartesian product of lists) and
  return the combined result.
* ``con.search_attributes(...)`` — sweep over column sets and check
  functional dependencies against a target column.

See ``duckloop_readme.md`` for the full API and return shapes.
"""

from __future__ import annotations

import re
from typing import Any, Callable
import duckdb as _duckdb
from duckdb import *  # noqa: F401,F403  re-export the entire duckdb API

from ._render import _PLACEHOLDER_RE, _as_list, _render_parts
from . import _loop


_IDENT_RE = re.compile(r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)?$")


class LoopConnection:
    """Wrapper around ``duckdb.DuckDBPyConnection`` with templated-sweep
    helpers. Forwards every other attribute to the underlying duckdb
    connection.
    """

    def __init__(self, conn: _duckdb.DuckDBPyConnection):
        # Bypass __setattr__/__getattr__ machinery for the one real field.
        object.__setattr__(self, "_conn", conn)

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

    def loop_sql(
        self,
        template: str,
        *,
        prefix: str = "",
        where: Callable[..., bool] | None = None,
        distinct: bool = False,
        **kwargs: Any,
    ) -> tuple[str, dict]:
        """Render the looped SQL without executing it.

        Returns ``(sql, sql_params)``. ``sql_params`` contains only the
        scalar kwargs that were *not* loop variables.
        """
        parts, sql_params = _render_parts(
            template, where=where, distinct=distinct, **kwargs
        )
        sql = prefix + "\nUNION ALL\n".join(parts)
        return sql, sql_params

    def loop(self, *args, **kwargs):
        """Execute a templated query that loops over a list (or cartesian
        product of lists) of substitutions.

        Placeholders use Python format-string syntax: ``{name}``. Each
        placeholder name must have a matching keyword argument whose
        value is a list (or other iterable) of substitutions.

        DuckDB's own ``$name`` parameters are still supported — kwargs
        whose name does *not* appear as a ``{...}`` placeholder are
        forwarded to ``execute`` as normal SQL parameters.

        ``prefix`` is concatenated in front of each chunk's SQL (use it
        for a ``WITH name AS (...)`` CTE the per-iteration SELECTs
        reference).

        ``where`` is an optional ``callable(**loop_vars) -> bool`` that
        filters combinations. ``distinct=True`` dedupes combinations
        whose multisets of values are equal.

        See ``duckloop_readme.md`` for the exact accepted keyword
        arguments and the return shape.
        """
        return _loop.loop(self, *args, **kwargs)


def connect(
    *args: Any,
    memory_limit: str | None = None,
    threads: int | None = None,
    **kwargs: Any,
) -> LoopConnection:
    """Open a DuckDB database and return a ``LoopConnection``."""
    conn = _duckdb.connect(*args, **kwargs)
    if memory_limit is not None:
        conn.execute(f"PRAGMA memory_limit='{memory_limit}'")
    if threads is not None:
        conn.execute(f"PRAGMA threads={int(threads)}")
    return LoopConnection(conn)


# ---- optional high-level helpers ----------------------------------------------
# Optional helper subpackages are imported when present; a missing
# subpackage is silently skipped so the package works without it.

try:  # functional dependency helpers
    from .functional_dependency import (  # noqa: E402
        _build_fd_fragment,
        _VFD_FALSE_RE, _LIMIT_RE, _LIMIT_STRIP_RE, _HAS_ORDER_BY_RE,
        _detect_vfd_false, _parse_order_limit, _make_src_cte,
        _run_fd_sweep, search_attributes,
    )
    LoopConnection._run_fd_sweep = _run_fd_sweep
    LoopConnection.search_attributes = search_attributes
except ImportError:
    pass
