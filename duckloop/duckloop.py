"""Drop-in replacement for ``duckdb`` that adds templated-sweep helpers
on top of the standard connection.

Standard duckdb usage works unchanged via star-import. The wrapper
adds the following methods on the connection:

* ``con.loop(...)`` / ``con.loop_sql(...)`` -- render a SQL template
  once per element of a list (or cartesian product of lists) and
  ``UNION ALL`` the rendered parts.
"""

from __future__ import annotations

import re
from itertools import product
from typing import Any, Callable, Iterable

_MAX_MEMORY_LIMIT = "4GB"
_MAX_THREADS = 4

_MEM_UNITS: dict[str, int] = {
    "tb": 1024**4,
    "gb": 1024**3,
    "mb": 1024**2,
    "kb": 1024,
    "b":  1,
}


def _parse_mem_bytes(s: str) -> int:
    """Parse a memory string like '4GB' or '512MB' into bytes."""
    t = s.strip().lower()
    for unit, factor in _MEM_UNITS.items():
        if t.endswith(unit):
            return int(float(t[: -len(unit)].strip()) * factor)
    raise ValueError(f"Unrecognized memory limit format: {s!r}")

import duckdb as _duckdb
from duckdb import *  # noqa: F401,F403  re-export the entire duckdb API
import pandas as _pd


_PLACEHOLDER_RE = re.compile(r"\{([A-Za-z_]\w*)\}")
_IDENT_RE = re.compile(r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)?$")
# Matches a prefix that is exactly one CTE: WITH name AS ( body )
_PREFIX_CTE_RE = re.compile(
    r"^\s*WITH\s+(\w+)\s+AS\s*\(\s*([\s\S]*)\s*\)\s*$",
    re.IGNORECASE,
)

# Operator-mirror map. ``a OP b`` is semantically identical to
# ``b MIRROR[OP] a`` whenever both OP and MIRROR[OP] are part of the
# sweep -- e.g. ``a < b`` and ``b > a`` are the same predicate.
# ``=`` and ``<>`` are self-mirror (symmetric in arguments).
_OP_MIRROR = {
    "<":  ">",
    ">":  "<",
    "<=": ">=",
    ">=": "<=",
    "=":  "=",
    "<>": "<>",
}


def _as_list(v: Any) -> list:
    if isinstance(v, str) or not isinstance(v, Iterable):
        return [v]
    return list(v)


def _resolve_source(source: str, alias: str = "_src") -> tuple[str, str]:
    """Translate a ``source`` argument into ``(cte_def, from_clause)``.

    If ``source`` looks like a plain identifier (``mytable``) or a
    schema-qualified one (``schema.mytable``), it is used directly and
    no CTE is needed; ``cte_def`` is the empty string.

    Otherwise the SQL is wrapped as a CTE definition ``_src AS
    (<source>)`` and ``from_clause`` becomes ``_src``. The caller
    assembles this with any other CTE definitions via :func:`_with`
    so all CTEs end up in a single ``WITH`` clause.

    This lets the templated builders accept either a table name or an
    arbitrary ``SELECT`` without a separate ``cte=`` parameter.
    """
    s = source.strip().rstrip(";")
    if _IDENT_RE.match(s):
        return "", s
    return f"{alias} AS (\n{s}\n)", alias


def _with(*ctes: str) -> str:
    """Build a single ``WITH`` clause from any non-empty CTE definitions,
    or an empty string if none are provided.

    Used to merge a source-CTE (from :func:`_resolve_source`) with
    builder-internal CTEs into one valid SQL statement.
    """
    items = [c for c in ctes if c]
    if not items:
        return ""
    return "WITH " + ",\n".join(items) + "\n"


def _render_parts(
    template: str,
    *,
    where: Callable[..., bool] | None = None,
    distinct: bool = False,
    **kwargs: Any,
) -> tuple[list[str], dict]:
    """Render template into a list of SQL parts and leftover sql_params."""
    loop_var_names = sorted(set(_PLACEHOLDER_RE.findall(template)))

    loop_vars: dict[str, list] = {}
    sql_params: dict[str, Any] = {}
    for k, v in kwargs.items():
        if k in loop_var_names:
            loop_vars[k] = _as_list(v)
        else:
            sql_params[k] = v

    missing = [n for n in loop_var_names if n not in loop_vars]
    if missing:
        raise ValueError(
            f"Template uses placeholders {missing} but no values "
            f"were passed for them. Pass them as keyword arguments."
        )

    keys = list(loop_vars.keys())
    if keys:
        combos = product(*[loop_vars[k] for k in keys]) if keys else [()]
    else:
        combos = [()]

    seen: set[tuple] = set()
    parts: list[str] = []
    for combo in combos:
        values = dict(zip(keys, combo))
        if where is not None and not where(**values):
            continue
        if distinct:
            fp = tuple(sorted(values.values(), key=repr))
            if fp in seen:
                continue
            seen.add(fp)
        parts.append(template.format(**values))

    if not parts:
        raise ValueError("Loop produced 0 queries (filter excluded all combinations).")

    return parts, sql_params


class LoopConnection:
    """Wrapper around ``duckdb.DuckDBPyConnection`` with templated-sweep
    helpers. Forwards every other attribute to the underlying duckdb
    connection.
    """

    def __init__(self, conn: _duckdb.DuckDBPyConnection):
        # Bypass __setattr__/__getattr__ machinery for the one real field.
        object.__setattr__(self, "_conn", conn)

    # ------------------------------------------------------------------ #
    # Transparent forwarding to the underlying connection.
    # ------------------------------------------------------------------ #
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

    # ------------------------------------------------------------------ #
    # Core looping API.
    # ------------------------------------------------------------------ #
    def loop_sql(
        self,
        template: str,
        *,
        prefix: str = "",
        suffix: str = "",
        separator: str = "\nUNION ALL\n",
        where: Callable[..., bool] | None = None,
        distinct: bool = False,
        **kwargs: Any,
    ) -> tuple[str, dict]:
        """Render the looped SQL without executing it.

        Returns ``(sql, sql_params)``. ``sql_params`` contains only the
        scalar kwargs that were *not* loop variables -- i.e. the ones
        the caller intended as DuckDB ``$name`` parameters.
        """
        parts, sql_params = _render_parts(
            template, where=where, distinct=distinct, **kwargs
        )
        sql = prefix + separator.join(parts) + suffix
        return sql, sql_params

    def loop(
        self,
        template: str,
        *,
        prefix: str = "",
        suffix: str = "",
        separator: str = "\nUNION ALL\n",
        where: Callable[..., bool] | None = None,
        distinct: bool = False,
        batch_size: int | None = 4,
        **kwargs: Any,
    ) -> "_pd.DataFrame":
        """Execute a templated query that loops over column lists.

        Placeholders use Python format-string syntax: ``{name}``. Each
        placeholder name must have a matching keyword argument whose
        value is a list (or other iterable) of substitutions. The
        template is rendered once per element of the cartesian product
        of those lists and the rendered SQL fragments are joined with
        ``UNION ALL``.

        DuckDB's own ``$name`` parameters are still supported -- kwargs
        whose name does *not* appear as a ``{...}`` placeholder are
        forwarded to ``execute`` as normal SQL parameters.

        ``prefix`` is emitted once before the union (use it for a CTE
        the per-iteration SELECTs reference). ``suffix`` is emitted
        once after (use it for ``ORDER BY`` etc.).

        ``where`` is an optional ``callable(**loop_vars) -> bool`` that
        filters combinations. ``distinct=True`` dedupes combinations
        whose multisets of values are equal -- i.e. ``(a=x, b=y)`` and
        ``(a=y, b=x)`` collapse to one. Handy for symmetric pair
        sweeps; combine with a ``where=lambda a, b: a != b`` filter to
        also drop the diagonal.

        ``batch_size=None`` (default) — all parts in one UNION ALL query.
        ``batch_size=N`` — execute N parts per UNION ALL, concat results.
        ``batch_size=1`` — fully sequential, one query at a time.
        When batching, ``suffix`` is applied post-concat via an in-memory
        DuckDB query rather than inline.

        Returns a ``pandas.DataFrame``.
        """
        parts, sql_params = _render_parts(
            template, where=where, distinct=distinct, **kwargs
        )

        if batch_size is None:
            chunks = [parts]
            per_batch_suffix = suffix
            post_suffix = ""
        else:
            chunks = [parts[i:i + batch_size] for i in range(0, len(parts), batch_size)]
            per_batch_suffix = ""
            post_suffix = suffix

        m = _PREFIX_CTE_RE.match(prefix) if prefix else None
        mat_name: str | None = None

        if m:
            mat_name, mat_body = m.group(1), m.group(2).strip()
            self._conn.execute(
                f"CREATE OR REPLACE TEMP TABLE {mat_name} AS (\n{mat_body}\n)"
            )
            effective_prefix = ""
        else:
            effective_prefix = prefix

        try:
            dfs: list[_pd.DataFrame] = []
            for chunk in chunks:
                batch_sql = effective_prefix + separator.join(chunk) + per_batch_suffix
                dfs.append(self._conn.execute(batch_sql, sql_params).df())
        finally:
            if mat_name:
                self._conn.execute(f"DROP TABLE IF EXISTS {mat_name}")

        result = _pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]

        if post_suffix:
            tmp = _duckdb.connect()
            tmp.register("_result", result)
            result = tmp.execute(f"SELECT * FROM _result {post_suffix}").df()
            tmp.close()

        return result


# ------------------------------------------------------------------ #
# Factory
# ------------------------------------------------------------------ #

def connect(
    *args: Any,
    memory_limit: str | None = None,
    threads: int | None = None,
    **kwargs: Any,
) -> LoopConnection:
    """Open a DuckDB database and return a ``LoopConnection``.

    ``memory_limit`` and ``threads`` default to ``4GB`` and ``4`` respectively
    and may not exceed those values.
    """
    if memory_limit is not None:
        if _parse_mem_bytes(memory_limit) > _parse_mem_bytes(_MAX_MEMORY_LIMIT):
            memory_limit = _MAX_MEMORY_LIMIT
    else:
        memory_limit = _MAX_MEMORY_LIMIT
    
    if threads is not None:
        if threads > _MAX_THREADS:
            threads = _MAX_THREADS
    else:
        threads = _MAX_THREADS
    conn = _duckdb.connect(*args, **kwargs)
    conn.execute(f"PRAGMA memory_limit='{memory_limit}'")
    conn.execute(f"PRAGMA threads={int(threads)}")
    return LoopConnection(conn)