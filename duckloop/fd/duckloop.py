"""Drop-in replacement for ``duckdb`` that adds templated-sweep helpers
on top of the standard connection.

Standard duckdb usage works unchanged via star-import. The wrapper
adds the following methods on the connection:

* ``con.loop(...)`` / ``con.loop_sql(...)`` -- render a SQL template
  once per element of a list (or cartesian product of lists) and
  ``UNION ALL`` the rendered parts.
* ``con.search_attributes(...)`` -- sweep over column sets and check
  functional dependencies against a target column.
* ``con.search_conjunctions(...)`` -- predicate-agnostic conjunction
  builder: takes any list of boolean SQL strings and reports
  match/nonmatch counts for every ``conj_depth``-sized AND
  combination.
* ``con.partition_query(...)`` -- run an arbitrary aggregate query
  once per partition predicate and stack the results, prefixed with
  a ``partition`` label column.
* ``con.partition_query_by_values(...)`` / ``..._by_relational(...)``
  / ``..._by_bins(...)`` -- thin wrappers that build the partitions
  dict from a sweep spec (distinct values / `A op B` inequalities /
  quantile buckets) and delegate to ``partition_query``.
* ``con.partition_query_sweep(...)`` -- run categorical / continuous /
  relational partition sweeps over the same ``(source, query)``,
  optionally rank the result, and return a single DataFrame. Supports
  a two-stage sampled mode for cheap shortlisting on large sources.

The templated builders all accept a ``source`` argument that is
either a plain table/view name or an arbitrary ``SELECT`` (auto-wrapped
as a CTE), so the caller can label, filter, or pre-aggregate rows
inline without first materializing a temp view.

``connect()`` accepts ``memory_limit=`` and ``threads=`` kwargs that
emit the corresponding ``PRAGMA`` automatically. The defaults are
``8GB`` / ``8`` threads, and user-supplied values are capped at those.
"""

from __future__ import annotations

import logging
import math
import re
import uuid
from itertools import combinations, product
from typing import Any, Callable, Iterable, Sequence

import duckdb as _duckdb
from duckdb import *  # noqa: F401,F403  re-export the entire duckdb API
import pandas as _pd


# ---------------------------------------------------------------------------
# Module-level constants
# ---------------------------------------------------------------------------

_MAX_MEMORY_LIMIT = "8GB"
_MAX_THREADS = 8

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

# Default chunk size for builders that emit ``UNION ALL`` over many
# rendered branches. ``1`` means each branch executes as its own SQL
# statement -- minimum peak memory at the cost of more round-trips.
_DEFAULT_CHUNK_SIZE = 1


# ---------------------------------------------------------------------------
# Module-level helpers
# ---------------------------------------------------------------------------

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
    (<source>)`` and ``from_clause`` becomes ``_src``.

    This lets callers accept either a table name or an arbitrary
    ``SELECT`` without a separate ``cte=`` parameter.
    """
    s = source.strip().rstrip(";")
    if _IDENT_RE.match(s):
        return "", s
    return f"{alias} AS (\n{s}\n)", alias


def _with(*ctes: str) -> str:
    """Build a single ``WITH`` clause from any non-empty CTE definitions,
    or an empty string if none are provided.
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


def _build_fd_fragment(
    cols: tuple[str, ...],
    target: str,
    src_ref: str,
    bin_cols: dict[str, int],
    inner_metrics: str,
    extra_metrics: str,
) -> str:
    """Build one SQL SELECT fragment checking FD for a single column set."""
    col_label = ", ".join(cols)
    binned = {c: bin_cols[c] for c in cols if c in bin_cols}
    inner_sql = f",\n        {inner_metrics}" if inner_metrics else ""
    extra_sql = f",\n    {extra_metrics}" if extra_metrics else ""

    if binned:
        bin_exprs: list[str] = []
        group_keys: list[str] = []
        for c in cols:
            if c in binned:
                alias = f"_bin_{c}"
                bin_exprs.append(
                    f"NTILE({binned[c]}) OVER (ORDER BY {c}) AS {alias}"
                )
                group_keys.append(alias)
            else:
                bin_exprs.append(c)
                group_keys.append(c)
        bin_exprs.append(target)
        gk = ", ".join(group_keys)
        bin_sel = ", ".join(bin_exprs)
        return (
            f"SELECT\n"
            f"    '{col_label}' AS determinant_cols,\n"
            f"    BOOL_OR(ndv > 1) AS violates_fd{extra_sql}\n"
            f"FROM (\n"
            f"    SELECT {gk}, COUNT(DISTINCT {target}) AS ndv{inner_sql}\n"
            f"    FROM (\n"
            f"        SELECT {bin_sel}\n"
            f"        FROM {src_ref}\n"
            f"    ) _b\n"
            f"    GROUP BY {gk}\n"
            f") _g"
        )
    else:
        cols_str = ", ".join(cols)
        return (
            f"SELECT\n"
            f"    '{col_label}' AS determinant_cols,\n"
            f"    BOOL_OR(ndv > 1) AS violates_fd{extra_sql}\n"
            f"FROM (\n"
            f"    SELECT {cols_str}, COUNT(DISTINCT {target}) AS ndv{inner_sql}\n"
            f"    FROM {src_ref}\n"
            f"    GROUP BY {cols_str}\n"
            f") _g"
        )


# ---- 2-pass suffix analysis helpers ----------------------------------------

# Detects predicates on violates_fd that are semantically equivalent to
# violates_fd = FALSE (i.e. the caller wants only non-violating candidates).
_VFD_FALSE_RE = re.compile(
    r"violates_fd\s*=\s*(?:false|0)"               # = FALSE | = 0
    r"|violates_fd\s+IS\s+(?:NOT\s+TRUE|FALSE)"    # IS FALSE | IS NOT TRUE
    r"|violates_fd\s*(?:!=|<>)\s*TRUE"             # != TRUE | <> TRUE
    r"|violates_fd\s+IN\s*\(\s*FALSE\s*\)"         # IN (FALSE)
    r"|NOT\s+\(?violates_fd\)?",                   # NOT violates_fd | NOT (violates_fd)
    re.IGNORECASE,
)

_LIMIT_RE = re.compile(
    r"\bLIMIT\s+(\d+)(?:\s+OFFSET\s+(\d+))?",
    re.IGNORECASE,
)
# Strips the LIMIT [OFFSET] clause (including leading whitespace/newlines).
_LIMIT_STRIP_RE = re.compile(
    r"\s*\bLIMIT\s+\d+(?:\s+OFFSET\s+\d+)?",
    re.IGNORECASE,
)
_HAS_ORDER_BY_RE = re.compile(r"\bORDER\s+BY\b", re.IGNORECASE)

def _detect_vfd_false(suffix: str) -> bool:
    """Return True if suffix contains a violates_fd = False equivalent predicate."""
    return bool(_VFD_FALSE_RE.search(suffix))


def _parse_order_limit(suffix: str) -> "tuple[int, int] | None":
    """Return (limit_k, offset_o) if suffix has both ORDER BY and LIMIT, else None."""
    m = _LIMIT_RE.search(suffix)
    if m is None or not _HAS_ORDER_BY_RE.search(suffix):
        return None
    return int(m.group(1)), int(m.group(2) or 0)

def _make_src_cte(s: str, sample: "float | None") -> "tuple[str, str]":
    """Return (prefix, src_ref) for source SQL string *s* and sample fraction.

    Bernoulli (row-level) sampling is used so that small tables are sampled
    correctly — DuckDB's default system sampling returns 0 rows for tables
    that fit in a single block.
    """
    if sample is not None:
        pct = f"{sample * 100:g} PERCENT (bernoulli)"
        if _IDENT_RE.match(s):
            body = f"SELECT * FROM {s} USING SAMPLE {pct}"
        else:
            body = f"SELECT * FROM (\n{s}\n) USING SAMPLE {pct}"
        return f"WITH _src AS (\n{body}\n)", "_src"
    if _IDENT_RE.match(s):
        return "", s
    return f"WITH _src AS (\n{s}\n)", "_src"


# ---- Partition / ranking helpers --------------------------------------------

def _parse_rank_by(rank_by) -> tuple[list[str], list[bool]]:
    """Normalise a ``rank_by`` spec into ``(columns, ascending_flags)``
    suitable for ``pandas.DataFrame.sort_values``.

    Accepted shapes:

    * single string ``"col"`` (descending by default; ``"+col"`` for
      ascending, ``"-col"`` for descending)
    * sequence whose elements are either the strings above or
      ``("col", direction)`` 2-tuples, where ``direction`` is one of
      ``"asc"`` / ``"ascending"`` / ``True`` / ``"desc"`` /
      ``"descending"`` / ``False``.
    """
    if isinstance(rank_by, str):
        rank_by = [rank_by]
    cols: list[str] = []
    ascending: list[bool] = []
    for item in rank_by:
        if isinstance(item, str):
            if item.startswith("-"):
                cols.append(item[1:]); ascending.append(False)
            elif item.startswith("+"):
                cols.append(item[1:]); ascending.append(True)
            else:
                cols.append(item); ascending.append(False)
        elif isinstance(item, (tuple, list)) and len(item) == 2:
            col, direction = item
            if isinstance(direction, bool):
                cols.append(col); ascending.append(direction)
            elif isinstance(direction, str):
                d = direction.lower()
                if d in ("asc", "ascending"):
                    cols.append(col); ascending.append(True)
                elif d in ("desc", "descending"):
                    cols.append(col); ascending.append(False)
                else:
                    raise ValueError(
                        f"rank_by: unknown sort direction {direction!r}; "
                        "use 'asc'/'desc' or a bool"
                    )
            else:
                raise ValueError(
                    f"rank_by: sort direction must be str or bool, "
                    f"got {direction!r}"
                )
        else:
            raise ValueError(
                f"rank_by: each entry must be a str or (col, direction) "
                f"pair, got {item!r}"
            )
    if not cols:
        raise ValueError("rank_by must reference at least one column.")
    return cols, ascending


def _sql_literal(v: Any) -> str | None:
    """Render a Python value as a SQL literal usable in a WHERE clause.

    Returns ``None`` to signal that the value is NULL/NaN (the caller
    should emit ``IS NULL`` rather than ``= NULL``). Strings, dates,
    timestamps and other ``str()``-able values are single-quoted with
    embedded quotes escaped; numbers and booleans render bare.
    """
    if v is None:
        return None
    if isinstance(v, float) and v != v:  # NaN
        return None
    # pd.NA from nullable Int64/boolean dtypes, pd.NaT for datetimes; isna
    # can raise on exotic scalars, so guard.
    try:
        if bool(_pd.isna(v)):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float)):
        return repr(v)
    s = str(v).replace("'", "''")
    return f"'{s}'"


def _eq_predicate(col: str, v: Any) -> str:
    lit = _sql_literal(v)
    return f"{col} IS NULL" if lit is None else f"{col} = {lit}"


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

        ``batch_size=4`` (default) — execute 4 parts per UNION ALL, concat results.
        ``batch_size=N`` — execute N parts per UNION ALL, concat results.
        ``batch_size=1`` — fully sequential, one query at a time.
        ``batch_size=None`` — all parts in one UNION ALL query.
        When batch_size is not None, ``suffix`` is applied post-concat via an
        in-memory DuckDB query rather than inline.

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

    def _run_fd_sweep(
        self,
        col_sets: "list[tuple[str, ...]]",
        target: str,
        src_ref: str,
        prefix: str,
        bin_cols: "dict[str, int]",
        inner_metrics: str,
        extra_metrics: str,
        suffix: str,
    ) -> "_pd.DataFrame":
        fragments = [
            _build_fd_fragment(c, target, src_ref, bin_cols, inner_metrics, extra_metrics)
            for c in col_sets
        ]
        return self.loop(
            "{_q}",
            _q=fragments,
            prefix=prefix,
            suffix=suffix,
            batch_size=4,
        )

    def search_attributes(
        self,
        source: str,
        target: str,
        *,
        cols: "list[str] | list[list[str]]",
        depth: int = 1,
        bin_cols: "dict[str, int] | None" = None,
        inner_metrics: str = "",
        extra_metrics: str = "",
        suffix: str = "",
        sample: "float | None" = None,
    ) -> "_pd.DataFrame":
        """Sweep over column sets and check the functional dependency C → target.

        Mode is detected from the type of ``cols``:
          - Flat list of strings → auto mode:
              depth=1  every single column is tested as a unary determinant.
              depth=2  every unordered pair (upper triangle, no self-pairs).
          - List of lists/tuples → explicit mode: exactly those sets are tested.

        Each output row represents one column set C and contains:
          ``determinant_cols`` — comma-joined names of C.
          ``violates_fd``      — True if any C-group has COUNT(DISTINCT target) > 1.
          + any columns produced by ``extra_metrics``.

        ``bin_cols`` maps column names to NTILE bucket counts; matching
        columns are binned before grouping.

        ``inner_metrics`` — extra SQL expressions added to the inner GROUP BY
        SELECT alongside ``ndv`` (e.g. ``"COUNT(*) AS group_size"``).

        ``extra_metrics`` — extra SQL expressions added to the outer per-C
        SELECT; may reference ``ndv`` and any ``inner_metrics`` columns
        (e.g. ``"MAX(ndv) AS max_ndv, AVG(group_size) AS avg_group_size"``).

        ``sample`` — fraction of source rows to use (0 < sample ≤ 1).
        ``sample=1`` is treated identically to ``sample=None`` (no sampling).
        Otherwise the source is sampled via Bernoulli row-level sampling and
        the snapshot is materialized before any FD queries run.

        **2-pass optimisation** (applies when sample is None or ≥ 0.8):

        When ``suffix`` contains a ``violates_fd = False`` equivalent predicate
        or both ``ORDER BY`` and ``LIMIT``, a cheap pass-1 runs first on a 10 %
        Bernoulli sample with the full suffix minus the LIMIT clause:

          - The pass-1 result set (already filtered and sorted by the suffix)
            is used to determine which candidates proceed to pass-2.
          - If ``ORDER BY`` + ``LIMIT k [OFFSET o]`` are present, only
            candidates in the window [max(0, 4o−3k), min(N, 4k−3o))
            of the pass-1 ranking proceed to pass-2.

        Pass-2 runs on the full / user-sampled source with the complete suffix.
        """
        if bin_cols is None:
            bin_cols = {}
        if not cols:
            raise ValueError("cols must not be empty")
        if sample is not None and not (0 < sample <= 1):
            raise ValueError(f"sample must be in (0, 1], got {sample!r}")
        if sample == 1:
            sample = None

        if isinstance(cols[0], str):
            if depth == 1:
                col_sets: list[tuple[str, ...]] = [(c,) for c in cols]
            elif depth == 2:
                col_sets = [
                    (cols[i], cols[j])
                    for i in range(len(cols))
                    for j in range(i + 1, len(cols))
                ]
            else:
                raise ValueError(f"depth must be 1 or 2, got {depth!r}")
        else:
            col_sets = [tuple(s) for s in cols]

        if not col_sets:
            raise ValueError(
                "No column sets to sweep (cols has fewer than 2 entries for depth=2)."
            )

        s = source.strip().rstrip(";")

        # ---- 2-pass optimisation ----------------------------------------
        use_two_pass = sample is None or sample >= 0.8
        has_vfd      = _detect_vfd_false(suffix)
        order_limit  = _parse_order_limit(suffix)

        logging.info(f"use_two_pass={use_two_pass}, has_vfd={has_vfd}, order_limit={order_limit}")

        if use_two_pass and (has_vfd or order_limit is not None):
            # Pass 1: 10 % sample, full suffix minus the LIMIT clause.
            # Keeping WHERE / ORDER BY / HAVING intact ensures the pass-1
            # result is filtered and sorted the same way pass-2 will be,
            # so the Case-2 window can be read directly from the row order.
            suffix_no_limit = _LIMIT_STRIP_RE.sub("", suffix).strip()
            p1_prefix, p1_src = _make_src_cte(s, 0.2)
            logging.info(f"Pass1...")
            pass1 = self._run_fd_sweep(
                col_sets, target, p1_src, p1_prefix,
                bin_cols, inner_metrics, extra_metrics, suffix_no_limit,
            )
            logging.info("Done.")

            # pass1 already reflects all WHERE / ORDER BY from suffix_no_limit.
            # Use its result set directly — no need to re-check violates_fd.
            p1_labels = set(pass1["determinant_cols"])

            # Case 2: window around the ORDER BY ranking.
            # pass1 is already sorted by the suffix ORDER BY — no re-sort needed.
            if order_limit is not None:
                lim_k, off_o = order_limit
                n = len(pass1)
                lower = max(0, 4 * off_o - 3 * lim_k)
                upper = min(n, 4 * lim_k - 3 * off_o)
                if lower < upper:
                    p1_labels = set(pass1.iloc[lower:upper]["determinant_cols"])

            remaining = [cs for cs in col_sets if ", ".join(cs) in p1_labels]
            logging.info(f"Selectivity: {len(remaining)}/{len(col_sets)} candidates proceed to pass 2.")
            if not remaining:
                return pass1.iloc[0:0].copy()

            # Pass 2: full / user-sampled source, full suffix, pruned candidates
            p2_prefix, p2_src = _make_src_cte(s, sample)
            logging.info("Pass2...")
            return self._run_fd_sweep(
                remaining, target, p2_src, p2_prefix,
                bin_cols, inner_metrics, extra_metrics, suffix,
            )

        # ---- single-pass (default) --------------------------------------
        prefix, src_ref = _make_src_cte(s, sample)
        return self._run_fd_sweep(
            col_sets, target, src_ref, prefix,
            bin_cols, inner_metrics, extra_metrics, suffix,
        )

    # ------------------------------------------------------------------ #
    # Internal helpers: chunked execution + source materialization.
    # ------------------------------------------------------------------ #
    # The partition-sweep builders below each render N SQL branches and
    # combine them with ``UNION ALL``. Issuing all N as one SQL forces
    # duckdb to plan / execute every branch in a single query, which
    # holds N hash tables / aggregate states in memory simultaneously.
    # The helpers here let each builder run the branches in small
    # chunks (default one branch per round-trip) and concatenate the
    # per-chunk DataFrames in pandas, so peak memory tracks one branch
    # rather than the full sweep.
    #
    # Source materialization is the second half of the optimization:
    # when ``source`` is an inline ``SELECT``, evaluating it inside
    # every chunk would defeat the chunking. ``_materialize_source``
    # copies the rows into a temp table once up front so the chunked
    # branches scan an already-materialized identifier.

    def _execute_chunked(
        self,
        parts: Sequence[str],
        *,
        chunk_size: int = _DEFAULT_CHUNK_SIZE,
        sql_params: dict | None = None,
        prefix: str = "",
        suffix: str = "",
        separator: str = "\nUNION ALL\n",
    ) -> _pd.DataFrame:
        """Execute ``parts`` in chunks of ``chunk_size`` and concatenate
        the resulting DataFrames.

        Each chunk runs as ``prefix + UNION ALL of chunk + suffix``.
        ``chunk_size <= 0`` (or ``None``) collapses to a single chunk
        -- equivalent to the pre-optimization single-SQL behavior.
        """
        if not parts:
            raise ValueError("No SQL parts to execute.")
        if chunk_size is None or chunk_size <= 0:
            chunk_size = len(parts)
        sql_params = sql_params or {}

        frames: list[_pd.DataFrame] = []
        for i in range(0, len(parts), chunk_size):
            chunk = parts[i : i + chunk_size]
            sql = prefix + separator.join(chunk) + suffix
            frames.append(self._conn.execute(sql, sql_params).df())

        if len(frames) == 1:
            return frames[0]
        return _pd.concat(frames, ignore_index=True)

    def _materialize_source(self, source: str) -> tuple[str, Callable[[], None]]:
        """Resolve ``source`` to a plain table identifier.

        For a plain (or schema-qualified) identifier, returns the name
        unchanged with a no-op cleanup. For an inline ``SELECT``,
        copies the rows into a temp table and returns the temp name
        plus a cleanup that drops it. Subsequent chunked sweeps then
        scan a real table once instead of re-evaluating the SELECT
        inside every chunk.
        """
        s = source.strip().rstrip(";")
        if _IDENT_RE.match(s):
            return s, lambda: None

        name = f"_dl_src_{uuid.uuid4().hex[:12]}"
        self._conn.execute(f"CREATE TEMP TABLE {name} AS {s}")

        def cleanup() -> None:
            try:
                self._conn.execute(f"DROP TABLE IF EXISTS {name}")
            except Exception:
                pass

        return name, cleanup

    # ------------------------------------------------------------------ #
    # Partition-based templated builders.
    # ------------------------------------------------------------------ #
    def search_conjunctions(
        self,
        source: str,
        target_predicate: str,
        predicates: Sequence[str],
        *,
        conj_depth: int = 2,
        min_match: int = 1,
        max_combos: int | None = None,
    ):
        """Evaluate AND-conjunctions of ``conj_depth`` predicates from
        ``predicates`` against ``target_predicate``.

        Takes any list of boolean SQL strings (e.g. the top-K rows of a
        previous sweep) and returns the match/nonmatch counts for every
        ``conj_depth``-sized combination of them.

        Combinations are unordered, so ``conj_depth=3`` over 20
        predicates emits ``C(20,3) = 1140`` UNION-ALL branches. Pass a
        smaller ``predicates`` list (or set ``max_combos``) to keep the
        generated SQL bounded.

        Returns
        -------
        pandas.DataFrame with columns ``predicate, match, nonmatch,
        share``, sorted by match desc.
        """
        if conj_depth < 1:
            raise ValueError(f"conj_depth must be >= 1, got {conj_depth}")

        pred_list = list(predicates)
        if len(pred_list) < conj_depth:
            raise ValueError(
                f"need at least {conj_depth} predicates for conj_depth={conj_depth}, "
                f"got {len(pred_list)}"
            )

        combos = list(combinations(pred_list, conj_depth))
        if max_combos is not None and len(combos) > max_combos:
            raise ValueError(
                f"search_conjunctions: {len(combos)} combinations exceeds "
                f"max_combos={max_combos}. Filter the predicates list first."
            )

        src, cleanup = self._materialize_source(source)
        try:
            parts = []
            for combo in combos:
                joined = " AND ".join(f"({p})" for p in combo)
                label = joined.replace("'", "''")
                parts.append(f"""
                    SELECT '{label}' AS predicate,
                           sum(CASE WHEN ({joined}) AND ({target_predicate}) THEN 1 ELSE 0 END) AS match,
                           sum(CASE WHEN ({joined}) AND NOT ({target_predicate}) THEN 1 ELSE 0 END) AS nonmatch
                    FROM {src}
                """)
            df = self._execute_chunked(parts)
        finally:
            cleanup()
        df = df[df["match"] >= min_match].reset_index(drop=True)
        df["share"] = df["match"] / (df["match"] + df["nonmatch"]).replace(0, 1)
        return df.sort_values(["match", "share"], ascending=False).reset_index(drop=True)

    def partition_query(
        self,
        source: str,
        query: str,
        partitions: dict[str, str],
    ):
        """Run an arbitrary aggregate query once per partition
        predicate and stack the results, prefixed with a ``partition``
        label column.

        The query references the partitioned source via the ``{src}``
        placeholder. For each ``(label, predicate)`` entry, the builder
        substitutes ``{src}`` with the source filtered by that
        predicate, prefixes a ``'<label>' AS partition`` column, and
        UNION-ALLs the parts.
        """
        if not partitions:
            raise ValueError("partition_query requires at least one partition.")
        if "{src}" not in query:
            raise ValueError(
                "query must reference the partitioned source via the {src} "
                "placeholder (e.g. 'SELECT ... FROM {src} GROUP BY ...')."
            )

        src, cleanup = self._materialize_source(source)
        try:
            parts = []
            for label, predicate in partitions.items():
                filtered = f"(SELECT * FROM {src} WHERE ({predicate}))"
                rendered = query.replace("{src}", filtered)
                label_lit = str(label).replace("'", "''")
                parts.append(f"""
                    SELECT '{label_lit}' AS partition, sub.*
                    FROM (
                        {rendered}
                    ) sub
                """)
            df = self._execute_chunked(parts)
        finally:
            cleanup()
        return df

    def _build_value_partitions(
        self,
        src: str,
        cols: Sequence[str],
        *,
        top_k: int | None = None,
        min_count: int = 1,
    ) -> dict[str, str]:
        """``{label -> predicate}`` for distinct-value partitions over
        ``cols`` in ``src``.
        """
        partitions: dict[str, str] = {}
        for c in cols:
            sql = (
                f"SELECT {c} AS val, count(*) AS n FROM {src} "
                f"GROUP BY {c} HAVING count(*) >= {int(min_count)} "
                f"ORDER BY n DESC"
            )
            if top_k is not None:
                sql += f" LIMIT {int(top_k)}"
            df_c = self._conn.execute(sql).df()
            for v in df_c["val"].tolist():
                lit = _sql_literal(v)
                label = f"{c}={'NULL' if lit is None else str(v)}"
                partitions[label] = _eq_predicate(c, v)
        return partitions

    def _build_bin_partitions(
        self,
        src: str,
        cols: Sequence[str],
        *,
        n_bins: int = 10,
    ) -> dict[str, str]:
        """``{label -> predicate}`` for quantile-bucket partitions over
        ``cols`` in ``src``.
        """
        if n_bins < 1:
            raise ValueError(f"n_bins must be >= 1, got {n_bins}")
        partitions: dict[str, str] = {}
        for c in cols:
            qs = [i / n_bins for i in range(n_bins + 1)]
            select_list = ", ".join(
                f"quantile_cont({c}, {q}) AS q{i}" for i, q in enumerate(qs)
            )
            row = self._conn.execute(
                f"SELECT {select_list} FROM {src}"
            ).fetchone()
            thresholds = list(row)
            seen_pred: set[str] = set()
            for i in range(n_bins):
                lo, hi = thresholds[i], thresholds[i + 1]
                if lo is None or hi is None:
                    continue
                lo_lit, hi_lit = _sql_literal(lo), _sql_literal(hi)
                cmp_hi = "<=" if i == n_bins - 1 else "<"
                pred = f"{c} >= {lo_lit} AND {c} {cmp_hi} {hi_lit}"
                if pred in seen_pred:
                    continue
                seen_pred.add(pred)
                label = f"{c} q{i+1}/{n_bins} [{lo}, {hi}]"
                partitions[label] = pred
        return partitions

    def _build_relational_partitions(
        self,
        cols: Sequence[str] | Sequence[tuple[str, str]],
        *,
        ops: Sequence[str] = ("<", "<=", ">", ">="),
        pair_filter: Callable[..., bool] | None = None,
    ) -> dict[str, str]:
        """``{label -> predicate}`` for ``A op B`` relational partitions.
        """
        cols_list = list(cols)
        if not cols_list:
            return {}
        is_pair_mode = isinstance(cols_list[0], (tuple, list))
        if is_pair_mode:
            pairs = [tuple(p) for p in cols_list]
            bad = [p for p in pairs if len(p) != 2]
            if bad:
                raise ValueError(
                    f"partition_query_by_relational: pair-mode entries must be 2-tuples, "
                    f"got {bad[0]!r}"
                )
            if pair_filter is not None:
                pairs = [(a, b) for (a, b) in pairs if pair_filter(a, b)]
        else:
            wf = pair_filter if pair_filter is not None else (lambda a, b: a != b)
            pairs = [(a, b) for a in cols_list for b in cols_list if wf(a, b)]

        partitions: dict[str, str] = {}
        for (a, b) in pairs:
            for op in ops:
                pred = f"{a} {op} {b}"
                partitions[pred] = pred
        return partitions

    def partition_query_by_values(
        self,
        source: str,
        query: str,
        cols: Sequence[str],
        *,
        top_k: int | None = None,
        min_count: int = 1,
    ):
        """Run ``query`` once per ``(column, distinct_value)`` partition.
        """
        if not cols:
            raise ValueError("partition_query_by_values requires at least one column.")

        src, cleanup = self._materialize_source(source)
        try:
            partitions = self._build_value_partitions(
                src, cols, top_k=top_k, min_count=min_count
            )
            if not partitions:
                raise ValueError(
                    "partition_query_by_values: no values survived min_count/top_k filters."
                )
            return self.partition_query(src, query, partitions)
        finally:
            cleanup()

    def partition_query_by_relational(
        self,
        source: str,
        query: str,
        cols: Sequence[str] | Sequence[tuple[str, str]],
        *,
        ops: Sequence[str] = ("<", "<=", ">", ">="),
        pair_filter: Callable[..., bool] | None = None,
    ):
        """Run ``query`` once per ``A op B`` relational predicate.
        """
        if not list(cols):
            raise ValueError("partition_query_by_relational requires at least one column or pair.")

        partitions = self._build_relational_partitions(
            cols, ops=ops, pair_filter=pair_filter
        )
        if not partitions:
            raise ValueError(
                "partition_query_by_relational: no (pair, op) combinations remain."
            )
        src, cleanup = self._materialize_source(source)
        try:
            return self.partition_query(src, query, partitions)
        finally:
            cleanup()

    def partition_query_by_bins(
        self,
        source: str,
        query: str,
        cols: Sequence[str],
        *,
        n_bins: int = 10,
    ):
        """Run ``query`` once per quantile-bucket partition.
        """
        if not cols:
            raise ValueError("partition_query_by_bins requires at least one column.")
        if n_bins < 1:
            raise ValueError(f"n_bins must be >= 1, got {n_bins}")

        src, cleanup = self._materialize_source(source)
        try:
            partitions = self._build_bin_partitions(src, cols, n_bins=n_bins)
            if not partitions:
                raise ValueError(
                    "partition_query_by_bins: no buckets produced (all-NULL columns?)."
                )
            return self.partition_query(src, query, partitions)
        finally:
            cleanup()

    def _rank_sweep(self, raw, *, rank_by, top_k):
        """Sort a stacked sweep frame by ``rank_by`` and trim to ``top_k``.
        """
        cols, ascending = _parse_rank_by(rank_by)
        missing = [c for c in cols if c not in raw.columns]
        if missing:
            raise ValueError(
                f"rank_by columns missing from sweep output: {missing}. "
                f"Available columns: {list(raw.columns)}"
            )
        dup = raw.groupby(["kind", "partition"]).size()
        if (dup > 1).any():
            sample = dup[dup > 1].head(3).to_dict()
            raise ValueError(
                "rank_by requires the user query to produce one row per "
                "partition, but the sweep output has duplicate "
                f"(kind, partition) entries. Sample: {sample}. Either "
                "rewrite the query to aggregate to one row per partition "
                "or omit rank_by to keep the raw multi-row output."
            )
        out = raw.sort_values(cols, ascending=ascending).reset_index(drop=True)
        if top_k is not None:
            out = out.head(int(top_k)).reset_index(drop=True)
        return out

    def partition_query_sweep(
        self,
        source: str,
        query: str,
        *,
        categorical: dict | None = None,
        continuous: dict | None = None,
        relational: dict | None = None,
        rank_by: "str | Sequence[str | tuple[str, Any]] | None" = None,
        top_k: int | None = 20,
        sample_frac: float | None = 0.1,
        seed: int | None = 42,
        prune_predicate: str | None = None,
        sample_results_path: "str | None" = "partition_sweep_sample_results.csv",
    ):
        """Run categorical / continuous / relational partition sweeps over the
        same ``(source, query)``, optionally rank the result, and return a
        single DataFrame.

        Each kwarg, when supplied, is forwarded as ``**kwargs`` to the
        matching specialised builder:

        * ``categorical`` -> :meth:`partition_query_by_values`
          (e.g. ``{"cols": [...], "top_k": 20, "min_count": 10}``)
        * ``continuous``  -> :meth:`partition_query_by_bins`
          (e.g. ``{"cols": [...], "n_bins": 10}``)
        * ``relational``  -> :meth:`partition_query_by_relational`
          (e.g. ``{"cols": [...], "ops": ("<", "<=", ">", ">=", "=")}``)

        When ``rank_by`` is supplied, the sweep is sorted globally (across
        all kinds, not per-kind) by the named columns and optionally trimmed
        to ``top_k`` rows.

        Two-stage sampled mode
        ----------------------
        Setting ``sample_frac`` (e.g. ``0.1`` for 10%) switches to a
        two-stage flow:

          1. Predicates are constructed once against the FULL source so
             selection criteria reflect the true distribution.
          2. The per-partition aggregate runs against a fresh bernoulli
             sample of the source, ranked by ``rank_by``, and the top
             ``2 * top_k`` partitions are kept.
          3. Those finalists are re-scored against the full source and
             the top ``top_k`` are returned.
        """
        specs = [
            ("categorical", categorical,
             self._build_value_partitions, self.partition_query_by_values),
            ("continuous",  continuous,
             self._build_bin_partitions,   self.partition_query_by_bins),
            ("relational",  relational,
             self._build_relational_partitions, self.partition_query_by_relational),
        ]
        active = [(k, kw, build, fn) for (k, kw, build, fn) in specs if kw]
        if not active:
            raise ValueError(
                "partition_query_sweep requires at least one of "
                "categorical, continuous, relational."
            )
        if top_k is not None and rank_by is None:
            raise ValueError("top_k requires rank_by to be specified.")
        if sample_frac is not None and not (0 < float(sample_frac) <= 1):
            raise ValueError(
                f"sample_frac must be in (0, 1], got {sample_frac}"
            )
        use_sampled = (
            sample_frac is not None and rank_by is not None and top_k is not None
        )
        if prune_predicate is not None and not use_sampled:
            raise ValueError(
                "prune_predicate is only meaningful in two-stage sampled mode "
                "(requires sample_frac, rank_by, and top_k)."
            )

        # ---- Single-pass path. ----
        if not use_sampled:
            src, cleanup = self._materialize_source(source)
            try:
                pieces = []
                for kind, kw, _build, fn in active:
                    df = fn(source=src, query=query, **kw)
                    df.insert(0, "kind", kind)
                    pieces.append(df)
                raw = _pd.concat(pieces, ignore_index=True)
            finally:
                cleanup()
            if rank_by is None:
                return raw
            return self._rank_sweep(raw, rank_by=rank_by, top_k=top_k)

        # ---- Two-stage sampled path. ----
        src, cleanup_src = self._materialize_source(source)
        sample_name = f"_dl_sample_{uuid.uuid4().hex[:12]}"
        pct = float(sample_frac) * 100.0
        seed_clause = f", {int(seed)}" if seed is not None else ""
        try:
            # Build predicates once on the FULL source so selection
            # (top-K values, quantile bins) reflects ground truth.
            per_kind: dict[str, dict[str, str]] = {}
            for kind, kw, build, _fn in active:
                sig_kw = dict(kw)
                cols_arg = sig_kw.pop("cols")
                if kind == "relational":
                    parts = build(cols_arg, **sig_kw)
                else:
                    parts = build(src, cols_arg, **sig_kw)
                per_kind[kind] = parts
            if not any(per_kind.values()):
                raise ValueError(
                    "partition_query_sweep (sampled): no partitions produced "
                    "by any kind."
                )

            # Stage 1: score every partition on a sample of the source.
            self._conn.execute(
                f"CREATE TEMP TABLE {sample_name} AS "
                f"SELECT * FROM {src} "
                f"USING SAMPLE {pct} PERCENT (bernoulli{seed_clause})"
            )
            try:
                pieces1 = []
                for kind, parts in per_kind.items():
                    if not parts:
                        continue
                    df = self.partition_query(sample_name, query, parts)
                    df.insert(0, "kind", kind)
                    pieces1.append(df)
                sample_scored = _pd.concat(pieces1, ignore_index=True)
                if prune_predicate is not None:
                    prune_view = f"_dl_prune_{uuid.uuid4().hex[:12]}"
                    self._conn.register(prune_view, sample_scored)
                    try:
                        sample_scored = self._conn.execute(
                            f"SELECT * FROM {prune_view} "
                            f"WHERE {prune_predicate}"
                        ).df()
                    finally:
                        try:
                            self._conn.unregister(prune_view)
                        except Exception:
                            pass
                if sample_results_path is not None:
                    sample_scored.to_csv(sample_results_path, index=False)
                shortlist = self._rank_sweep(
                    sample_scored, rank_by=rank_by, top_k=2 * int(top_k)
                )
            finally:
                try:
                    self._conn.execute(f"DROP TABLE IF EXISTS {sample_name}")
                except Exception:
                    pass

            # Stage 2: re-score the shortlist on the full source.
            sub_per_kind: dict[str, dict[str, str]] = {k: {} for k in per_kind}
            for _, row in shortlist[["kind", "partition"]].iterrows():
                k, lab = row["kind"], row["partition"]
                sub_per_kind[k][lab] = per_kind[k][lab]

            pieces2 = []
            for kind, parts in sub_per_kind.items():
                if not parts:
                    continue
                df = self.partition_query(src, query, parts)
                df.insert(0, "kind", kind)
                pieces2.append(df)
            full_scored = _pd.concat(pieces2, ignore_index=True)
        finally:
            cleanup_src()

        return self._rank_sweep(full_scored, rank_by=rank_by, top_k=int(top_k))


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

    ``memory_limit`` and ``threads`` default to ``8GB`` and ``8`` respectively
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
