"""Drop-in replacement for ``duckdb`` that adds templated-sweep helpers
on top of the standard connection.

Standard duckdb usage works unchanged via star-import. The wrapper
adds the following methods on the connection:

* ``con.loop(...)`` / ``con.loop_sql(...)`` -- render a SQL template
  once per element of a list (or cartesian product of lists) and
  ``UNION ALL`` the rendered parts.

* ``con.search_determinant_attributes(...)`` -- sweep candidate attribute
  sets and count, for each, how many groups violate functional dependency
  ``cols → target``. Returns group-level and row-level violation stats.

* ``con.count_distinct_values(...)`` -- count distinct value
  combinations for each candidate attribute set, with a
  ``uniqueness_ratio`` showing how close the set is to a unique key.

The templated builders all accept a ``source`` argument that is
either a plain table/view name or an arbitrary ``SELECT`` (auto-wrapped
as a CTE), so the caller can label, filter, or pre-aggregate rows
inline without first materializing a temp view.

``connect()`` always emits ``PRAGMA memory_limit='4GB'`` and
``PRAGMA threads=4`` on every new connection.

See ``duckloop_fd.README.md`` for full usage examples.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from itertools import product
from typing import Any, Callable, Sequence

import duckdb as _duckdb
from duckdb import *  # noqa: F401,F403  re-export the entire duckdb API


_PLACEHOLDER_RE = re.compile(r"\{([A-Za-z_]\w*)\}")
_IDENT_RE = re.compile(r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)?$")
_JOIN_RE = re.compile(r"\bJOIN\b", re.IGNORECASE)
_MAX_JOINS = 5


def _check_join_count(source: str) -> None:
    """Raise if a SQL source contains more than _MAX_JOINS JOIN keywords."""
    s = source.strip().rstrip(";")
    if _IDENT_RE.match(s):
        return  # plain table name — no joins possible
    n = len(_JOIN_RE.findall(s))
    if n > _MAX_JOINS:
        raise ValueError(
            f"source contains {n} JOINs; at most {_MAX_JOINS} are allowed "
            f"to avoid materialising a large intermediate result in memory. "
            f"Split the source into smaller queries with fewer joins."
        )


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
            combos = product(*[loop_vars[k] for k in keys])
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
        **kwargs: Any,
    ) -> _duckdb.DuckDBPyConnection:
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

        Returns the underlying ``DuckDBPyConnection`` so the standard
        ``.df() / .fetchall() / .arrow()`` chain still works.
        """
        sql, sql_params = self.loop_sql(
            template,
            prefix=prefix,
            suffix=suffix,
            separator=separator,
            where=where,
            distinct=distinct,
            **kwargs,
        )
        return self._conn.execute(sql, sql_params)

    # ------------------------------------------------------------------ #
    # Templated builders.
    # ------------------------------------------------------------------ #
    def search_determinant_attributes(
        self,
        source: str,
        target: str,
        cols: "Sequence[str] | Sequence[Sequence[str]]",
        *,
        depth: int = 1,
        sweep_filter: "Callable[..., bool] | None" = None,
    ):
        """Sweep candidate attribute sets and measure how well each
        functionally determines ``target``.

        For each candidate attribute set -- one column, a column pair, or
        an arbitrary column set -- groups ``source`` by that set and counts, for
        every group, the number of distinct ``target`` values (``d``).  A group
        with ``d > 1`` is a *violation* of the FD ``attr_set → target``.

        Returns one row per candidate with both **group-level** stats
        (how many groups violate) and **row-level** stats (how many rows fall
        inside violating groups).

        Two input modes for ``cols``:

        * **Flat list of strings** (``["x", "y", "z"]``): auto mode.  ``depth=1``
          tests each column individually; ``depth=2`` tests every unique
          unordered pair (self-pairs excluded).  ``O(|cols|)`` or
          ``O(|cols|^2 / 2)`` SQL branches.
        * **List of lists/tuples** (``[["x"], ["x","y"], ["x","y","z"]]``):
          explicit mode.  Each entry is tested as-is, regardless of its length.
          ``depth`` is ignored.  ``O(|sets|)`` SQL branches.

        Parameters
        ----------
        source : str
            Table/view name or ``SELECT`` (CTE-wrapped automatically).  Pass a
            pre-joined ``SELECT`` to sweep columns that span multiple tables.
            At most 5 JOIN keywords are allowed; more will raise a
            ``ValueError`` to prevent a large intermediate result from
            exhausting memory.
        target : str
            The column whose functional determination is being tested.
        cols : sequence of str, or sequence of sequences of str
            Flat list of columns (auto mode) or explicit list of column sets.
        depth : 1 or 2
            Auto-mode only.  ``1`` sweeps single columns; ``2`` sweeps pairs.
        sweep_filter : callable, optional
            Auto-mode only.  Skips candidates that do not satisfy the
            predicate.  For ``depth=1``, called as ``sweep_filter(c=col)``
            and any column for which it returns ``False`` is excluded.  For
            ``depth=2``, called as ``sweep_filter(a=col_a, b=col_b)`` and
            any pair for which it returns ``False`` is excluded.
            Ignored in explicit mode.

        Returns
        -------
        pandas.DataFrame with columns:

        ``attr_set``
            String representation of the candidate attribute set.
        ``violations``
            Number of groups with ``d > 1``.  0 means the FD holds exactly.
        ``clean_groups``
            Number of groups with ``d <= 1`` (perfectly determined, including
            groups where every ``target`` value is NULL).
        ``total_groups``
            Total distinct groups (``violations + clean_groups``).
        ``max_d``
            Maximum distinct ``target`` values in any single group.  1 means all
            groups are clean; higher values indicate the worst-case fan-out.
        ``avg_d``
            Average distinct ``target`` values per group.  Close to 1.0 = mostly
            clean; significantly above 1.0 = widespread non-determinism.
        ``n_violation_rows``
            Total rows that belong to a violating group (``d > 1``).  Rows that
            cannot be explained by a single target value for their attr_set key.
        ``n_clean_rows``
            Total rows that belong to a clean group (``d <= 1``).
        ``total_rows``
            Total rows in ``source`` (``n_violation_rows + n_clean_rows``).
        ``violation_rate``
            ``violations / total_groups`` -- fraction of groups that violate.
        ``row_violation_rate``
            ``n_violation_rows / total_rows`` -- fraction of rows that fall in
            a violating group.  A near-zero value means the FD holds for almost
            all data even if some edge-case groups formally violate it.

        Sorted by ``violations`` ascending, then ``n_violation_rows`` ascending,
        so exact-FD candidates (``violations = 0``) surface first.

        """
        # Auto depth=1 -- which single column already determines profit?
        # df = con.search_determinant_attributes(
        #     source="store_sales",
        #     target="ss_net_profit",
        #     cols=["ss_store_sk", "ss_item_sk", "ss_promo_sk"],
        #     depth=1,
        # )
        # df[df["violations"] == 0]   # exact FDs

        # Auto depth=2 -- which column pair fully determines profit?
        # con.search_determinant_attributes(
        #     source="store_sales",
        #     target="ss_net_profit",
        #     cols=["ss_store_sk", "ss_item_sk", "ss_promo_sk"],
        #     depth=2,
        # )

        # Explicit mode -- test specific candidate sets of any size:
        # con.search_determinant_attributes(
        #     source="""
        #         SELECT ss.*, d.d_year
        #         FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
        #     """,
        #     target="ss_net_profit",
        #     cols=[["ss_store_sk"], ["ss_store_sk", "d_year"], ["ss_item_sk", "ss_promo_sk"]],
        # )

        _check_join_count(source)
        src_cte, src = _resolve_source(source)
        prefix = _with(src_cte)

        cols_list = list(cols)
        is_explicit = bool(cols_list) and isinstance(cols_list[0], (list, tuple))

        if is_explicit:
            cols_csvs = []
            for cset in cols_list:
                cset = list(cset)
                if not cset:
                    raise ValueError(
                        "search_determinant_attributes: each explicit set must be non-empty."
                    )
                cols_csvs.append(", ".join(cset))
            if not cols_csvs:
                raise ValueError("search_determinant_attributes: cols list is empty.")
            df = self.loop(
                f"""
                SELECT '{{cols_csv}}' AS attr_set,
                       SUM(CASE WHEN d > 1 THEN 1 ELSE 0 END)        AS violations,
                       SUM(CASE WHEN d <= 1 THEN 1 ELSE 0 END)       AS clean_groups,
                       COUNT(*)                                        AS total_groups,
                       MAX(d)                                          AS max_d,
                       AVG(d)                                          AS avg_d,
                       SUM(CASE WHEN d > 1 THEN n_rows ELSE 0 END)   AS n_violation_rows,
                       SUM(CASE WHEN d <= 1 THEN n_rows ELSE 0 END)  AS n_clean_rows,
                       SUM(n_rows)                                     AS total_rows
                FROM (
                    SELECT {{cols_csv}}, COUNT(DISTINCT {target}) AS d, COUNT(*) AS n_rows
                    FROM {src}
                    GROUP BY {{cols_csv}}
                ) _grp
                """,
                prefix=prefix,
                cols_csv=cols_csvs,
            ).df()

        elif depth == 1:
            df = self.loop(
                f"""
                SELECT '{{c}}' AS attr_set,
                       SUM(CASE WHEN d > 1 THEN 1 ELSE 0 END)        AS violations,
                       SUM(CASE WHEN d <= 1 THEN 1 ELSE 0 END)       AS clean_groups,
                       COUNT(*)                                        AS total_groups,
                       MAX(d)                                          AS max_d,
                       AVG(d)                                          AS avg_d,
                       SUM(CASE WHEN d > 1 THEN n_rows ELSE 0 END)   AS n_violation_rows,
                       SUM(CASE WHEN d <= 1 THEN n_rows ELSE 0 END)  AS n_clean_rows,
                       SUM(n_rows)                                     AS total_rows
                FROM (
                    SELECT {{c}}, COUNT(DISTINCT {target}) AS d, COUNT(*) AS n_rows
                    FROM {src}
                    GROUP BY {{c}}
                ) _grp
                """,
                prefix=prefix,
                c=cols_list,
                where=sweep_filter,
                distinct=True,
            ).df()

        elif depth == 2:
            df = self.loop(
                f"""
                SELECT '{{a}}, {{b}}' AS attr_set,
                       SUM(CASE WHEN d > 1 THEN 1 ELSE 0 END)        AS violations,
                       SUM(CASE WHEN d <= 1 THEN 1 ELSE 0 END)       AS clean_groups,
                       COUNT(*)                                        AS total_groups,
                       MAX(d)                                          AS max_d,
                       AVG(d)                                          AS avg_d,
                       SUM(CASE WHEN d > 1 THEN n_rows ELSE 0 END)   AS n_violation_rows,
                       SUM(CASE WHEN d <= 1 THEN n_rows ELSE 0 END)  AS n_clean_rows,
                       SUM(n_rows)                                     AS total_rows
                FROM (
                    SELECT {{a}}, {{b}}, COUNT(DISTINCT {target}) AS d, COUNT(*) AS n_rows
                    FROM {src}
                    GROUP BY {{a}}, {{b}}
                ) _grp
                """,
                prefix=prefix,
                a=cols_list, b=cols_list,
                where=(lambda a, b: a != b and sweep_filter(a, b)) if sweep_filter else (lambda a, b: a != b),
                distinct=True,
            ).df()

        else:
            raise ValueError(f"depth must be 1 or 2 in auto mode, got {depth}")

        total_groups = df["total_groups"].replace(0, 1)
        total_rows   = df["total_rows"].replace(0, 1)
        df["violation_rate"]     = df["violations"]      / total_groups
        df["row_violation_rate"] = df["n_violation_rows"] / total_rows
        return (
            df.sort_values(["violations", "n_violation_rows"])
              .reset_index(drop=True)
        )

    def count_distinct_values(
        self,
        source: str,
        cols: "Sequence[str] | Sequence[Sequence[str]]",
        *,
        depth: int = 1,
        sweep_filter: "Callable[..., bool] | None" = None,
    ):
        """Count distinct value combinations for each candidate attribute set.

        For each attribute set in ``cols``, count how many distinct value
        combinations appear in ``source``.  Comparing this with ``total_rows``
        via the ``uniqueness_ratio`` output tells you how close a candidate is to
        being a unique key: a ratio of 1.0 means the attribute set already
        identifies every row uniquely, while a low ratio means many rows collapse
        to the same group.

        Two input modes for ``cols``:

        * **Flat list of strings**: auto mode.  ``depth=1`` sweeps each column
          individually; ``depth=2`` sweeps every unique unordered pair
          (self-pairs excluded).
        * **List of lists/tuples**: explicit mode.  Each entry is a column set
          of any size.  ``depth`` is ignored.

        Parameters
        ----------
        source : str
            Table/view name or ``SELECT`` (CTE-wrapped automatically).  At
            most 5 JOIN keywords are allowed; more will raise a ``ValueError``
            to prevent a large intermediate result from exhausting memory.
        cols : sequence of str, or sequence of sequences of str
            Flat list (auto mode) or explicit list of column sets (explicit mode).
        depth : 1 or 2
            Auto-mode only.
        sweep_filter : callable, optional
            Auto-mode only.  Skips candidates that do not satisfy the
            predicate.  For ``depth=1``, called as ``sweep_filter(c=col)``
            and any column for which it returns ``False`` is excluded.  For
            ``depth=2``, called as ``sweep_filter(a=col_a, b=col_b)`` and
            any pair for which it returns ``False`` is excluded.
            Ignored in explicit mode.

        Returns
        -------
        pandas.DataFrame with columns ``attr_set, n_distinct, total_rows,
        uniqueness_ratio``.

        * ``attr_set``: comma-separated string of the attribute set being measured.
        * ``n_distinct``: number of distinct value combinations for that set.
        * ``total_rows``: total rows in ``source``.
        * ``uniqueness_ratio``: ``n_distinct / total_rows``.  1.0 = unique key.

        Sorted by ``n_distinct`` descending (most granular candidates first).

        """
        # Single-column granularity sweep:
        # con.count_distinct_values(
        #     source="store_sales",
        #     cols=["ss_store_sk", "ss_item_sk", "ss_promo_sk"],
        #     depth=1,
        # )

        # Explicit sets of varying size:
        # con.count_distinct_values(
        #     source="store_sales",
        #     cols=[["ss_store_sk"], ["ss_store_sk", "ss_item_sk"]],
        # )
        _check_join_count(source)
        src_cte, src = _resolve_source(source)
        prefix = _with(src_cte)

        cols_list = list(cols)
        is_explicit = bool(cols_list) and isinstance(cols_list[0], (list, tuple))

        if is_explicit:
            cols_csvs = []
            for cset in cols_list:
                cset = list(cset)
                if not cset:
                    raise ValueError("count_distinct_values: each explicit set must be non-empty.")
                cols_csvs.append(", ".join(cset))
            if not cols_csvs:
                raise ValueError("count_distinct_values: cols list is empty.")
            df = self.loop(
                f"""
                SELECT '{{cols_csv}}' AS attr_set,
                       COUNT(*) AS n_distinct,
                       MAX(n_total) AS total_rows
                FROM (
                    SELECT DISTINCT {{cols_csv}}, COUNT(*) OVER () AS n_total
                    FROM {src}
                ) _d
                """,
                prefix=prefix,
                cols_csv=cols_csvs,
            ).df()

        elif depth == 1:
            df = self.loop(
                f"""
                SELECT '{{c}}' AS attr_set,
                       COUNT(*) AS n_distinct,
                       MAX(n_total) AS total_rows
                FROM (
                    SELECT DISTINCT {{c}}, COUNT(*) OVER () AS n_total
                    FROM {src}
                ) _d
                """,
                prefix=prefix,
                c=cols_list,
                where=sweep_filter,
                distinct=True,
            ).df()

        elif depth == 2:
            df = self.loop(
                f"""
                SELECT '{{a}}, {{b}}' AS attr_set,
                       COUNT(*) AS n_distinct,
                       MAX(n_total) AS total_rows
                FROM (
                    SELECT DISTINCT {{a}}, {{b}}, COUNT(*) OVER () AS n_total
                    FROM {src}
                ) _d
                """,
                prefix=prefix,
                a=cols_list, b=cols_list,
                where=(lambda a, b: a != b and sweep_filter(a, b)) if sweep_filter else (lambda a, b: a != b),
                distinct=True,
            ).df()

        else:
            raise ValueError(f"depth must be 1 or 2 in auto mode, got {depth}")

        df["uniqueness_ratio"] = df["n_distinct"] / df["total_rows"].replace(0, 1)
        return df.sort_values("n_distinct", ascending=False).reset_index(drop=True)


def connect(*args: Any, **kwargs: Any) -> LoopConnection:
    """Open a duckdb database and return a ``LoopConnection`` wrapper.

    Forwards ``*args`` / ``**kwargs`` to ``duckdb.connect`` unchanged.
    Always applies ``PRAGMA memory_limit='4GB'`` and ``PRAGMA threads=4``.

    ```python
    con = duckloop_fd.connect("warehouse.duckdb", read_only=True)
    ```
    """
    con = LoopConnection(_duckdb.connect(*args, **kwargs))
    con._conn.execute("PRAGMA memory_limit='4GB'")
    con._conn.execute("PRAGMA threads=4")
    return con
