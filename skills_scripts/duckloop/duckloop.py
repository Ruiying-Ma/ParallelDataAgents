"""Drop-in replacement for ``duckdb`` that adds templated-sweep helpers
on top of the standard connection.

Standard duckdb usage works unchanged via star-import. The wrapper
adds the following methods on the connection:

* ``con.loop(...)`` / ``con.loop_sql(...)`` -- render a SQL template
  once per element of a list (or cartesian product of lists) and
  ``UNION ALL`` the rendered parts.

* ``con.search_predicates(...)`` -- per-column or per-pair sweep that
  counts, for each (column, value) bucket, how many rows in the source
  satisfy a target boolean predicate vs not. Optional ``binning``
  parameter for continuous columns (quantile buckets).

* ``con.search_relational_predicates(...)`` -- sweep predicates of the
  form ``A op B`` where A and B are *both columns* in the source.
  Optional ``conj_depth=2`` to AND-conjoin the top-K single-inequality
  predicates.

* ``con.compare_distributions(...)`` -- per-column distribution
  summary (min/max/avg/stddev/quantiles) split by a boolean label,
  with a ``non_overlapping`` flag when the positive and negative
  ranges don't intersect.

* ``con.validate_predicates(...)`` -- evaluate a batch of candidate
  boolean predicates against a reference predicate, returning the
  standard confusion matrix plus precision and recall. Predicates
  may contain single quotes (string literals).

* ``con.self_join_trend(...)`` -- render a templated period-over-period
  self-join on a source, optionally split into multiple labelled
  partitions in one query. ``extra_metrics`` lets callers add
  arbitrary aggregates alongside ``metric_y1``/``metric_y2``.

* ``con.period_ratio(...)`` -- per-identity ratio of a metric in one
  period vs the same identity's metric across reference periods.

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

``connect()`` accepts ``memory_limit=`` and ``threads=`` kwargs that
emit the corresponding ``PRAGMA`` automatically.

See ``duckloop.README.md`` for full usage examples.
"""

from __future__ import annotations

import re
from itertools import product
from typing import Any, Callable, Iterable, Sequence

import duckdb as _duckdb
from duckdb import *  # noqa: F401,F403  re-export the entire duckdb API


_PLACEHOLDER_RE = re.compile(r"\{([A-Za-z_]\w*)\}")
_IDENT_RE = re.compile(r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)?$")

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
    def search_predicates(
        self,
        source: str,
        target_predicate: str,
        cols: Sequence[str],
        *,
        depth: int = 1,
        min_match: int = 1,
        pair_filter: Callable[..., bool] | None = None,
        binning: str | None = None,
        n_bins: int = 10,
    ):
        """Per-column or per-column-pair predicate-share sweep.

        For each (column, value) bucket -- or each (col_a, val_a,
        col_b, val_b) cell when ``depth=2`` -- count how many rows of
        ``source`` satisfy ``target_predicate`` (``match``) and how
        many do not (``nonmatch``). The caller derives shares,
        rankings, or any other slicing from the raw counts.

        For continuous numeric columns, pass ``binning="ntile"`` to
        bucket each column into ``n_bins`` quantile buckets before
        sweeping. Output rows then carry ``bucket_lo`` and
        ``bucket_hi`` so the caller can read off the threshold range
        each bucket spans.

        Common applications: discovering which attribute values
        concentrate the rows of interest (high cost, A/B test
        conversions, fraud flags, churn, missing-value clusters), or
        ruling out columns whose distribution is even across the
        target.

        Parameters
        ----------
        source : str
            Either a table/view name or an arbitrary ``SELECT``.
            ``SELECT``\\ s are auto-wrapped as a CTE so callers can
            label, filter, or restrict to a sub-population inline --
            no temp view required.
        target_predicate : str
            Boolean SQL expression that classifies each row as
            ``match`` (true) or ``nonmatch`` (false).
        cols : sequence of str
            Columns to sweep. For ``depth=2`` the cartesian product
            is reduced to the upper triangle (``a < b``) by default;
            override with ``pair_filter``.
        depth : 1 or 2
            Number of columns combined per output row.
        min_match : int, default 1
            Drop output rows where ``match < min_match``. Useful to
            silence single-occurrence noise.
        pair_filter : callable(a, b) -> bool, optional
            Custom filter for ``depth=2``. Default is ``a < b``.
        binning : ``"ntile"`` or ``None``, default ``None``
            Bucketing strategy for ``cols``. ``None`` groups by
            distinct values (suitable for categoricals).
            ``"ntile"`` partitions each column into ``n_bins``
            quantile buckets via ``ntile()``.
            Only supported at ``depth=1``.
        n_bins : int, default 10
            Number of quantile buckets when ``binning="ntile"``.

        Returns
        -------
        pandas.DataFrame with columns:
            depth=1, binning=None  : ``col, val, match, nonmatch``
            depth=1, binning=ntile : ``col, bucket, bucket_lo, bucket_hi, match, nonmatch``
            depth=2                : ``col_a, col_b, val_a, val_b, match, nonmatch``
        """
        src_cte, src = _resolve_source(source)
        prefix = _with(src_cte)

        if binning is not None and depth != 1:
            raise ValueError("binning is only supported at depth=1.")
        if binning not in (None, "ntile"):
            raise ValueError(f"binning must be None or 'ntile', got {binning!r}")

        if depth == 1 and binning is None:
            df = self.loop(
                f"""
                SELECT '{{c}}' AS col,
                       CAST({{c}} AS VARCHAR) AS val,
                       sum(CASE WHEN ({target_predicate}) THEN 1 ELSE 0 END) AS match,
                       sum(CASE WHEN NOT ({target_predicate}) THEN 1 ELSE 0 END) AS nonmatch
                FROM {src}
                GROUP BY {{c}}
                """,
                prefix=prefix,
                c=list(cols),
            ).df()
        elif depth == 1 and binning == "ntile":
            # Wrap source in a subquery that adds an ntile bucket per
            # row, then aggregate per bucket. We use a placeholder
            # column name unlikely to clash with caller columns.
            df = self.loop(
                f"""
                SELECT '{{c}}' AS col,
                       __dl_bucket__ AS bucket,
                       min({{c}}) AS bucket_lo,
                       max({{c}}) AS bucket_hi,
                       sum(CASE WHEN ({target_predicate}) THEN 1 ELSE 0 END) AS match,
                       sum(CASE WHEN NOT ({target_predicate}) THEN 1 ELSE 0 END) AS nonmatch
                FROM (
                    SELECT *, ntile({n_bins}) OVER (ORDER BY {{c}}) AS __dl_bucket__
                    FROM {src}
                )
                GROUP BY __dl_bucket__
                """,
                prefix=prefix,
                c=list(cols),
            ).df()
        elif depth == 2:
            wf = pair_filter if pair_filter is not None else (lambda a, b: a < b)
            df = self.loop(
                f"""
                SELECT '{{a}}' AS col_a, '{{b}}' AS col_b,
                       CAST({{a}} AS VARCHAR) AS val_a,
                       CAST({{b}} AS VARCHAR) AS val_b,
                       sum(CASE WHEN ({target_predicate}) THEN 1 ELSE 0 END) AS match,
                       sum(CASE WHEN NOT ({target_predicate}) THEN 1 ELSE 0 END) AS nonmatch
                FROM {src}
                GROUP BY {{a}}, {{b}}
                """,
                prefix=prefix,
                a=list(cols), b=list(cols),
                where=wf,
            ).df()
        else:
            raise ValueError(f"depth must be 1 or 2, got {depth}")

        return df[df["match"] >= min_match].reset_index(drop=True)

    def search_relational_predicates(
        self,
        source: str,
        target_predicate: str,
        cols: Sequence[str] | Sequence[tuple[str, str]],
        *,
        ops: Sequence[str] = ("<", "<=", ">", ">="),
        min_match: int = 1,
        pair_filter: Callable[..., bool] | None = None,
        conj_depth: int = 1,
        conj_top_k: int = 20,
    ):
        """Sweep predicates of the form ``A op B`` where A and B are
        both columns of ``source``.

        Two input modes for ``cols``:

        * **Flat list of columns** (``["x", "y", "z"]``): for every
          ordered pair ``(a, b)`` of distinct columns and every
          operator in ``ops``, render ``a op b``. ``O(|cols|^2 *
          |ops|)`` SQL branches.
        * **Explicit pair list** (``[(a1, b1), (a2, b2), ...]``):
          only the supplied pairs are swept, one predicate ``ai op
          bi`` per (pair, op) combination. ``O(|pairs| * |ops|)``
          SQL branches -- use this when you already know which
          column pairs to compare (e.g. paired aliases ``cs1.x`` vs
          ``cs2.x``) and want to avoid the n^2 blow-up.

        For each rendered predicate, count how many rows of
        ``source`` satisfy it AND ``target_predicate`` (``match``)
        versus AND-NOT ``target_predicate`` (``nonmatch``). The output
        ranks single inequalities by ``match`` and ``share``.

        With ``conj_depth=2`` the call additionally evaluates AND-
        conjunctions of the top-K single inequalities (K =
        ``conj_top_k``) and reports the joint confusion matrix for
        each pair. This is the practical way to find compound
        predicates like ``cs2.x < cs1.x AND cs2.y > cs1.y`` without
        the full ``O(n^2)`` blow-up of pairwise exhaustive search.

        Common applications: finding cohorts in self-joined schemas
        (e.g. ``cs2.col`` vs ``cs1.col`` across paired aliases of the
        same dimension table), discovering "X exceeds Y" data-quality
        signals, and any analysis where the cohort-defining property
        is an inequality between two row-level columns.

        Parameters
        ----------
        source : str
            Table/view name or ``SELECT`` (CTE-wrapped automatically).
        target_predicate : str
            Boolean SQL expression that classifies each row as
            ``match`` (true) or ``nonmatch`` (false).
        cols : sequence of str, or sequence of (str, str) tuples
            Either a flat list of columns (cartesian-product mode) or
            an explicit list of ``(lhs, rhs)`` column pairs. Entries
            may be qualified (``"t.col"``) -- they are substituted
            directly into the SQL.
        ops : sequence of str, default ``("<", "<=", ">", ">=")``
            Comparison operators to try.
        min_match : int, default 1
            Drop output rows where ``match < min_match``.
        pair_filter : callable(a, b) -> bool, optional
            Custom filter applied to each ``(a, b)`` pair before SQL
            generation. In flat-list mode the default is ``a != b``
            (skip the trivial diagonal); in pair-list mode the
            default is no filter (the caller already chose the
            pairs).
        conj_depth : 1 or 2
            ``1`` returns only single inequalities. ``2`` additionally
            returns the top-K single inequalities AND-conjoined
            pairwise.
        conj_top_k : int, default 20
            Number of top single-inequality predicates fed into the
            depth-2 conjunction sweep.

        Returns
        -------
        pandas.DataFrame.
            ``conj_depth=1`` columns: ``lhs, op, rhs, match, nonmatch,
            share``.
            ``conj_depth=2`` columns: ``predicate, match, nonmatch,
            share`` where ``predicate`` is the AND-joined SQL string.
        """
        src_cte, src = _resolve_source(source)
        prefix = _with(src_cte)

        if conj_depth not in (1, 2):
            raise ValueError(f"conj_depth must be 1 or 2, got {conj_depth}")

        cols_list = list(cols)
        is_pair_mode = bool(cols_list) and isinstance(cols_list[0], (tuple, list))

        if is_pair_mode:
            pairs = [tuple(p) for p in cols_list]
            bad = [p for p in pairs if len(p) != 2]
            if bad:
                raise ValueError(
                    f"search_relational_predicates: pair-mode entries must be 2-tuples, "
                    f"got {bad[0]!r}"
                )
            if pair_filter is not None:
                pairs = [(a, b) for (a, b) in pairs if pair_filter(a, b)]
            ops_list = list(ops)
            parts = []
            for (a, b) in pairs:
                for op in ops_list:
                    parts.append(f"""
                        SELECT '{a}' AS lhs, '{op}' AS op, '{b}' AS rhs,
                               sum(CASE WHEN ({a} {op} {b}) AND ({target_predicate}) THEN 1 ELSE 0 END) AS match,
                               sum(CASE WHEN ({a} {op} {b}) AND NOT ({target_predicate}) THEN 1 ELSE 0 END) AS nonmatch
                        FROM {src}
                    """)
            if not parts:
                raise ValueError(
                    "search_relational_predicates: no (a, b) x op combinations remain "
                    "(pair list is empty or pair_filter excluded everything)."
                )
            sql = prefix + "\nUNION ALL\n".join(parts)
            df1 = self._conn.execute(sql).df()
        else:
            wf = pair_filter if pair_filter is not None else (lambda a, b: a != b)
            df1 = self.loop(
                f"""
                SELECT '{{a}}' AS lhs, '{{op}}' AS op, '{{b}}' AS rhs,
                       sum(CASE WHEN ({{a}} {{op}} {{b}}) AND ({target_predicate}) THEN 1 ELSE 0 END) AS match,
                       sum(CASE WHEN ({{a}} {{op}} {{b}}) AND NOT ({target_predicate}) THEN 1 ELSE 0 END) AS nonmatch
                FROM {src}
                """,
                prefix=prefix,
                a=cols_list, op=list(ops), b=cols_list,
                where=lambda a, op, b: wf(a, b),
            ).df()
        df1 = df1[df1["match"] >= min_match].reset_index(drop=True)
        df1["share"] = df1["match"] / (df1["match"] + df1["nonmatch"]).replace(0, 1)
        df1 = df1.sort_values(["match", "share"], ascending=False).reset_index(drop=True)

        if conj_depth == 1:
            return df1

        # conj_depth == 2: AND-conjoin the top-K single inequalities
        if len(df1) < 2:
            return df1

        top = df1.head(conj_top_k)
        triples = list(zip(top["lhs"], top["op"], top["rhs"]))
        pred_strs = [f"({a} {op} {b})" for a, op, b in triples]
        if len(pred_strs) < 2:
            return df1

        df2 = self.loop(
            f"""
            SELECT '{{p1}} AND {{p2}}' AS predicate,
                   sum(CASE WHEN ({{p1}} AND {{p2}}) AND ({target_predicate}) THEN 1 ELSE 0 END) AS match,
                   sum(CASE WHEN ({{p1}} AND {{p2}}) AND NOT ({target_predicate}) THEN 1 ELSE 0 END) AS nonmatch
            FROM {src}
            """,
            prefix=prefix,
            p1=pred_strs, p2=pred_strs,
            # lex-order pair to dedupe symmetric AND
            where=lambda p1, p2: p1 < p2,
        ).df()
        df2 = df2[df2["match"] >= min_match].reset_index(drop=True)
        df2["share"] = df2["match"] / (df2["match"] + df2["nonmatch"]).replace(0, 1)
        df2 = df2.sort_values(["match", "share"], ascending=False).reset_index(drop=True)
        return df2

    def search_determinant_attributes(
        self,
        source: str,
        target: str,
        cols: "Sequence[str] | Sequence[Sequence[str]]",
        *,
        depth: int = 1,
        filter_predicate: str = "TRUE",
        pair_filter: "Callable[..., bool] | None" = None,
    ):
        """Sweep candidate LHS attribute sets and measure how well each
        functionally determines ``target``.

        For each candidate left-hand side (LHS) -- one column, a column pair, or
        an arbitrary column set -- groups ``source`` by that LHS and counts, for
        every group, the number of distinct ``target`` values (``d``).  A group
        with ``d > 1`` is a *violation* of the FD ``LHS → target``.

        Returns one row per LHS candidate with both **group-level** stats
        (how many groups violate) and **row-level** stats (how many rows fall
        inside violating groups).

        Two input modes for ``cols``:

        * **Flat list of strings** (``["x", "y", "z"]``): auto mode.  ``depth=1``
          tests each column individually; ``depth=2`` tests every upper-triangular
          pair ``(a, b)`` with ``a < b`` by default.  ``O(|cols|)`` or
          ``O(|cols|^2 / 2)`` SQL branches.
        * **List of lists/tuples** (``[["x"], ["x","y"], ["x","y","z"]]``):
          explicit mode.  Each entry is tested as-is, regardless of its length.
          ``depth`` and ``pair_filter`` are ignored.  ``O(|sets|)`` SQL branches.

        Parameters
        ----------
        source : str
            Table/view name or ``SELECT`` (CTE-wrapped automatically).  Pass a
            pre-joined ``SELECT`` to sweep columns that span multiple tables.
        target : str
            The column whose functional determination is being tested (the RHS).
        cols : sequence of str, or sequence of sequences of str
            Flat list of columns (auto mode) or explicit list of column sets.
        depth : 1 or 2
            Auto-mode only.  ``1`` sweeps single columns; ``2`` sweeps pairs.
        filter_predicate : str, default ``"TRUE"``
            Boolean SQL expression restricting which rows are considered.
            Equivalent to a WHERE clause applied before grouping.
        pair_filter : callable(a, b) -> bool, optional
            Auto-mode ``depth=2`` only.  Custom filter on ``(a, b)`` pairs.
            Default is ``a < b`` (upper triangle; ``(x,y)`` and ``(y,x)``
            represent the same determinant set).

        Returns
        -------
        pandas.DataFrame with columns:

        ``lhs``
            String representation of the candidate attribute set.
        ``violations``
            Number of LHS-value groups with ``d > 1``.  0 means the FD holds
            exactly over the filtered rows.
        ``clean_groups``
            Number of LHS-value groups with ``d <= 1`` (perfectly determined,
            including groups where every ``target`` value is NULL).
        ``total_groups``
            Total distinct LHS-value groups (``violations + clean_groups``).
        ``max_d``
            Maximum distinct ``target`` values in any single group.  1 means all
            groups are clean; higher values indicate the worst-case fan-out.
        ``avg_d``
            Average distinct ``target`` values per group.  Close to 1.0 = mostly
            clean; significantly above 1.0 = widespread non-determinism.
        ``n_violation_rows``
            Total rows that belong to a violating group (``d > 1``).  Rows that
            cannot be explained by a single target value for their LHS key.
        ``n_clean_rows``
            Total rows that belong to a clean group (``d <= 1``).
        ``total_rows``
            Total rows in ``source`` satisfying ``filter_predicate``
            (``n_violation_rows + n_clean_rows``).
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

        # With a filter -- restrict to a sub-population before testing:
        # con.search_determinant_attributes(
        #     source="store_sales",
        #     target="ss_net_profit",
        #     cols=["ss_store_sk", "ss_item_sk"],
        #     depth=1,
        #     filter_predicate="ss_quantity > 0",
        # )
        src_cte, src = _resolve_source(source)
        prefix = _with(src_cte)

        cols_list = list(cols)
        is_explicit = bool(cols_list) and isinstance(cols_list[0], (list, tuple))

        # Inner subquery template: group by LHS cols, compute per-group d and n_rows.
        # Outer query: aggregate into group-level and row-level summary stats.
        def _outer(label: str, inner_sql: str) -> str:
            return f"""
                SELECT '{label}' AS lhs,
                       SUM(CASE WHEN d > 1 THEN 1 ELSE 0 END)        AS violations,
                       SUM(CASE WHEN d <= 1 THEN 1 ELSE 0 END)       AS clean_groups,
                       COUNT(*)                                        AS total_groups,
                       MAX(d)                                          AS max_d,
                       AVG(d)                                          AS avg_d,
                       SUM(CASE WHEN d > 1 THEN n_rows ELSE 0 END)   AS n_violation_rows,
                       SUM(CASE WHEN d <= 1 THEN n_rows ELSE 0 END)  AS n_clean_rows,
                       SUM(n_rows)                                     AS total_rows
                FROM ({inner_sql}) _grp
            """

        if is_explicit:
            parts = []
            for cset in cols_list:
                cset = list(cset)
                if not cset:
                    raise ValueError(
                        "search_determinant_attributes: each explicit set must be non-empty."
                    )
                cols_csv = ", ".join(cset)
                label = ", ".join(cset).replace("'", "''")
                inner = (
                    f"SELECT {cols_csv}, COUNT(DISTINCT {target}) AS d, COUNT(*) AS n_rows"
                    f" FROM {src} WHERE ({filter_predicate}) GROUP BY {cols_csv}"
                )
                parts.append(_outer(label, inner))
            if not parts:
                raise ValueError("search_determinant_attributes: cols list is empty.")
            sql = prefix + "\nUNION ALL\n".join(parts)
            df = self._conn.execute(sql).df()

        elif depth == 1:
            df = self.loop(
                f"""
                SELECT '{{c}}' AS lhs,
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
                    WHERE ({filter_predicate})
                    GROUP BY {{c}}
                ) _grp
                """,
                prefix=prefix,
                c=cols_list,
            ).df()

        elif depth == 2:
            wf = pair_filter if pair_filter is not None else (lambda a, b: a < b)
            df = self.loop(
                f"""
                SELECT '{{a}}, {{b}}' AS lhs,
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
                    WHERE ({filter_predicate})
                    GROUP BY {{a}}, {{b}}
                ) _grp
                """,
                prefix=prefix,
                a=cols_list, b=cols_list,
                where=lambda a, b: wf(a, b),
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
        filter_predicate: str = "TRUE",
        pair_filter: "Callable[..., bool] | None" = None,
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
          individually; ``depth=2`` sweeps every upper-triangular pair.
        * **List of lists/tuples**: explicit mode.  Each entry is a column set
          of any size.  ``depth`` and ``pair_filter`` are ignored.

        Parameters
        ----------
        source : str
            Table/view name or ``SELECT`` (CTE-wrapped automatically).
        cols : sequence of str, or sequence of sequences of str
            Flat list (auto mode) or explicit list of column sets (explicit mode).
        depth : 1 or 2
            Auto-mode only.
        filter_predicate : str, default ``"TRUE"``
            Boolean SQL expression restricting which rows are counted.
        pair_filter : callable(a, b) -> bool, optional
            Auto-mode ``depth=2`` only.  Default is ``a < b``.

        Returns
        -------
        pandas.DataFrame with columns ``attr_set, n_distinct, total_rows,
        uniqueness_ratio``.

        * ``attr_set``: comma-separated string of the attribute set being measured.
        * ``n_distinct``: number of distinct value combinations for that set.
        * ``total_rows``: total rows in ``source`` satisfying ``filter_predicate``.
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
        src_cte, src = _resolve_source(source)
        prefix = _with(src_cte)

        cols_list = list(cols)
        is_explicit = bool(cols_list) and isinstance(cols_list[0], (list, tuple))

        if is_explicit:
            parts = []
            for cset in cols_list:
                cset = list(cset)
                if not cset:
                    raise ValueError("count_distinct_values: each explicit set must be non-empty.")
                cols_csv = ", ".join(cset)
                label = ", ".join(cset).replace("'", "''")
                parts.append(f"""
                    SELECT '{label}' AS attr_set,
                           COUNT(*) AS n_distinct,
                           MAX(n_total) AS total_rows
                    FROM (
                        SELECT DISTINCT {cols_csv}, COUNT(*) OVER () AS n_total
                        FROM {src}
                        WHERE ({filter_predicate})
                    ) _d
                """)
            if not parts:
                raise ValueError("count_distinct_values: cols list is empty.")
            sql = prefix + "\nUNION ALL\n".join(parts)
            df = self._conn.execute(sql).df()

        elif depth == 1:
            df = self.loop(
                f"""
                SELECT '{{c}}' AS attr_set,
                       COUNT(*) AS n_distinct,
                       MAX(n_total) AS total_rows
                FROM (
                    SELECT DISTINCT {{c}}, COUNT(*) OVER () AS n_total
                    FROM {src}
                    WHERE ({filter_predicate})
                ) _d
                """,
                prefix=prefix,
                c=cols_list,
            ).df()

        elif depth == 2:
            wf = pair_filter if pair_filter is not None else (lambda a, b: a < b)
            df = self.loop(
                f"""
                SELECT '{{a}}, {{b}}' AS attr_set,
                       COUNT(*) AS n_distinct,
                       MAX(n_total) AS total_rows
                FROM (
                    SELECT DISTINCT {{a}}, {{b}}, COUNT(*) OVER () AS n_total
                    FROM {src}
                    WHERE ({filter_predicate})
                ) _d
                """,
                prefix=prefix,
                a=cols_list, b=cols_list,
                where=lambda a, b: wf(a, b),
            ).df()

        else:
            raise ValueError(f"depth must be 1 or 2 in auto mode, got {depth}")

        df["uniqueness_ratio"] = df["n_distinct"] / df["total_rows"].replace(0, 1)
        return df.sort_values("n_distinct", ascending=False).reset_index(drop=True)

    def validate_predicates(
        self,
        source: str,
        reference_predicate: str,
        predicates: Iterable[str],
        *,
        scope_predicate: str = "TRUE",
    ):
        """Batch-evaluate candidate boolean predicates against a
        reference predicate.

        For each ``p`` in ``predicates``, restricted to rows where
        ``scope_predicate`` holds, return the standard confusion-matrix
        cells plus precision and recall, treating ``reference_predicate``
        as the ground-truth label.

        Common applications: searching for the rule that best
        separates a labelled class, comparing several candidate cohort
        definitions, evaluating heuristics against an oracle, etc.

        Parameters
        ----------
        source : str
            Table/view name or ``SELECT`` (CTE-wrapped automatically).
        reference_predicate : str
            Boolean SQL expression treated as the ground-truth label.
        predicates : iterable of str
            Candidate boolean SQL expressions to evaluate.
        scope_predicate : str, default ``"TRUE"``
            Optional boolean expression restricting which rows count.

        Returns
        -------
        pandas.DataFrame with columns ``predicate, tp, fp, fn, tn,
        recall, precision``.

        Recall is ``tp / (tp + fn)`` (fraction of reference-positive
        rows captured); precision is ``tp / (tp + fp)`` (fraction of
        captured rows that are reference-positive).
        """
        src_cte, src = _resolve_source(source)
        prefix = _with(src_cte)

        # Render manually rather than via ``loop`` so we can SQL-escape
        # the predicate text in the ``predicate`` label column without
        # disturbing the predicate body. ``loop`` substitutes ``{p}``
        # in both positions identically; if ``p`` contains a single
        # quote (any string literal like ``i_size = 'large'``) the
        # label rendering breaks the SQL.
        parts = []
        for p in predicates:
            label = str(p).replace("'", "''")
            parts.append(f"""
                SELECT '{label}' AS predicate,
                       sum(CASE WHEN ({p}) AND ({reference_predicate}) THEN 1 ELSE 0 END) AS tp,
                       sum(CASE WHEN ({p}) AND NOT ({reference_predicate}) THEN 1 ELSE 0 END) AS fp,
                       sum(CASE WHEN NOT ({p}) AND ({reference_predicate}) THEN 1 ELSE 0 END) AS fn,
                       sum(CASE WHEN NOT ({p}) AND NOT ({reference_predicate}) THEN 1 ELSE 0 END) AS tn
                FROM {src}
                WHERE ({scope_predicate})
            """)
        if not parts:
            raise ValueError("validate_predicates requires at least one candidate predicate.")
        sql = prefix + "\nUNION ALL\n".join(parts)
        df = self._conn.execute(sql).df()
        df["recall"]    = df["tp"] / (df["tp"] + df["fn"]).replace(0, 1)
        df["precision"] = df["tp"] / (df["tp"] + df["fp"]).replace(0, 1)
        return df

    def compare_distributions(
        self,
        source: str,
        label_predicate: str,
        cols: Sequence[str],
        *,
        stats: Sequence[str] = ("min", "max", "avg", "stddev"),
    ):
        """Per-column distribution summary split by a boolean label.

        For every column in ``cols``, compute summary statistics over
        the rows where ``label_predicate`` is TRUE (the *positive*
        class) and over the rows where it is FALSE (the *negative*
        class), in one round-trip. Useful for "how does the cohort
        differ from the baseline?" inspection -- the output flags
        columns whose positive and negative ranges do NOT overlap, a
        cheap heuristic for finding clean numeric separators.

        Common applications: identifying which numeric columns
        concentrate the rows of interest, sanity-checking that a
        candidate cohort is meaningfully different from the rest, and
        finding columns whose ``min/max`` cleanly separate the two
        classes.

        Parameters
        ----------
        source : str
            Table/view name or ``SELECT`` (CTE-wrapped automatically).
        label_predicate : str
            Boolean SQL expression. Rows where it evaluates TRUE go
            into the *positive* bucket; rows where it evaluates FALSE
            go into the *negative* bucket.
        cols : sequence of str
            Numeric (or other orderable) columns to summarize.
        stats : sequence of str
            Per-bucket statistics to compute. Each element must be one
            of ``"min"``, ``"max"``, ``"avg"``, ``"stddev"``,
            ``"median"``, ``"p10"``, ``"p25"``, ``"p75"``, ``"p90"``.

        Returns
        -------
        pandas.DataFrame, one row per column in ``cols``, with
        columns ``col, n_pos, n_neg`` plus ``{stat}_pos`` and
        ``{stat}_neg`` for each requested stat. When both ``min`` and
        ``max`` are in ``stats``, an extra boolean ``non_overlapping``
        column flags columns where the positive range lies entirely
        above or entirely below the negative range -- i.e., a clean
        threshold separator exists.
        """
        src_cte, src = _resolve_source(source)
        prefix = _with(src_cte)

        # Map of stat -> (template needing substitution of expr `e`).
        # ``e`` is the column expression (with the bucket guard
        # already substituted in via CASE WHEN).
        stat_templates: dict[str, str] = {
            "min":    "min({e})",
            "max":    "max({e})",
            "avg":    "avg({e})",
            "stddev": "stddev_pop({e})",
            "median": "quantile_cont({e}, 0.5)",
            "p10":    "quantile_cont({e}, 0.1)",
            "p25":    "quantile_cont({e}, 0.25)",
            "p75":    "quantile_cont({e}, 0.75)",
            "p90":    "quantile_cont({e}, 0.9)",
        }
        unknown = [s for s in stats if s not in stat_templates]
        if unknown:
            raise ValueError(f"Unknown stat(s): {unknown}. "
                             f"Allowed: {sorted(stat_templates)}")

        select_parts: list[str] = []
        for stat in stats:
            tmpl = stat_templates[stat]
            pos_expr = tmpl.format(e=f"CASE WHEN ({label_predicate}) THEN {{c}} END")
            neg_expr = tmpl.format(e=f"CASE WHEN NOT ({label_predicate}) THEN {{c}} END")
            select_parts.append(f"{pos_expr} AS {stat}_pos")
            select_parts.append(f"{neg_expr} AS {stat}_neg")

        df = self.loop(
            f"""
            SELECT '{{c}}' AS col,
                   sum(CASE WHEN ({label_predicate}) THEN 1 ELSE 0 END) AS n_pos,
                   sum(CASE WHEN NOT ({label_predicate}) THEN 1 ELSE 0 END) AS n_neg,
                   { ', '.join(select_parts) }
            FROM {src}
            """,
            prefix=prefix,
            c=list(cols),
        ).df()

        if "min" in stats and "max" in stats:
            # Numeric comparison only meaningful where both buckets
            # have rows; mark non-overlap when pos.min > neg.max
            # (positive entirely above) or pos.max < neg.min
            # (positive entirely below).
            pos_above = df["min_pos"] > df["max_neg"]
            pos_below = df["max_pos"] < df["min_neg"]
            df["non_overlapping"] = (pos_above.fillna(False)
                                     | pos_below.fillna(False))
        return df

    def self_join_trend(
        self,
        source: str,
        *,
        join_on: Sequence[str],
        period_col: str,
        metric_y1: str,
        metric_y2: str,
        period_offset: int = 1,
        extra_join_predicate: str = "TRUE",
        partitions: dict[str, str] | None = None,
        extra_group_by: Sequence[str] = (),
        extra_metrics: dict[str, str] | None = None,
    ):
        """Period-over-period self-join over ``source``, optionally
        split into multiple labelled partitions.

        Joins ``source`` to itself on ``join_on`` with
        ``cs2.period_col = cs1.period_col + period_offset``. For each
        partition (a labelled row predicate), aggregates ``metric_y1``
        over the cs1 (earlier-period) side and ``metric_y2`` over the
        cs2 (later-period) side. All partitions are unioned in one
        query so the caller can compare side by side.

        Common applications: year-over-year sales comparisons, cohort
        retention metrics across time windows, A/B vs control trend
        differences, before/after measurements split by attribute.

        Parameters
        ----------
        source : str
            Table/view name or ``SELECT`` (CTE-wrapped automatically).
        join_on : sequence of str
            Identity columns matched between the cs1 and cs2 sides
            (e.g. ``["product_id", "store_id"]``).
        period_col : str
            Column carrying the period (year, month, week, etc.).
        metric_y1, metric_y2 : str
            SQL aggregate expressions. Use ``cs1.col`` and ``cs2.col``
            to refer to columns on the respective side.
        period_offset : int, default 1
            ``cs2.period_col = cs1.period_col + period_offset``.
        extra_join_predicate : str, default ``"TRUE"``
            Additional join condition (e.g.
            ``"cs2.cnt <= cs1.cnt"``). Use ``cs1.``/``cs2.`` prefixes.
        partitions : dict[str, str], optional
            Map of ``label -> row_predicate``. Each label produces one
            UNION-ALL part with rows restricted to that predicate.
            Default is a single partition labelled ``"all"`` matching
            all rows.
        extra_group_by : sequence of str
            Additional cs1 columns to GROUP BY (for finer slicing).
        extra_metrics : dict[str, str], optional
            Additional aggregate expressions to emit alongside
            ``metric_y1`` / ``metric_y2``. Each entry is
            ``{output_alias: SQL aggregate expression}``. Use
            ``cs1.``/``cs2.`` prefixes inside the expression. Useful
            when the trend you're reproducing has more than two
            aggregates (e.g. a ``COUNT(DISTINCT ...)`` row count).

        Returns
        -------
        pandas.DataFrame with columns
        ``partition, period1, period2, metric_y1, metric_y2, n_pairs``,
        plus any ``extra_metrics`` aliases and any ``extra_group_by``
        columns.
        """
        src_cte, src = _resolve_source(source)
        prefix = _with(src_cte)
        if not partitions:
            partitions = {"all": "TRUE"}

        join_clause = " AND ".join(f"cs1.{c} = cs2.{c}" for c in join_on)
        group_extra = (", " + ", ".join(f"cs1.{c}" for c in extra_group_by)
                       if extra_group_by else "")
        select_extra = group_extra
        extra_metric_select = ""
        if extra_metrics:
            extra_metric_select = ",\n                       " + ",\n                       ".join(
                f"({expr}) AS {alias}" for alias, expr in extra_metrics.items()
            )

        parts = []
        for label, predicate in partitions.items():
            parts.append(f"""
                SELECT '{label}' AS partition,
                       cs1.{period_col} AS period1,
                       cs2.{period_col} AS period2,
                       {metric_y1} AS metric_y1,
                       {metric_y2} AS metric_y2,
                       COUNT(*) AS n_pairs{extra_metric_select}
                       {select_extra}
                FROM (SELECT * FROM {src} WHERE ({predicate})) cs1,
                     (SELECT * FROM {src} WHERE ({predicate})) cs2
                WHERE {join_clause}
                  AND cs2.{period_col} = cs1.{period_col} + {period_offset}
                  AND ({extra_join_predicate})
                GROUP BY 1, 2, 3 {group_extra}
            """)
        sql = prefix + "\nUNION ALL\n".join(parts) + "\nORDER BY partition, period1"
        return self._conn.execute(sql).df()

    def period_ratio(
        self,
        source: str,
        *,
        metric: str,
        identity_cols: Sequence[str],
        period_col: str,
        target_period: Any,
        reference_periods: Sequence,
        aggregate: str = "AVG",
    ):
        """Per-identity ratio of a metric in one period vs another.

        For each identity (defined by ``identity_cols``) present in
        BOTH the ``target_period`` and the union of ``reference_periods``,
        compute the ratio
        ``aggregate(metric in target) / aggregate(metric in reference)``.

        Common applications: detecting items whose price drifted year
        over year, customers whose spend doubled in a period,
        constant-factor inflation in ETL pipelines, identifying
        outliers whose absolute values stay in range but whose
        relative values shifted.

        Parameters
        ----------
        source : str
            Table/view name or ``SELECT`` (CTE-wrapped automatically).
        metric : str
            Per-row SQL expression (e.g. ``"price"``, ``"qty * unit_cost"``).
        identity_cols : sequence of str
            Columns identifying the same entity across periods (e.g.
            ``["item_id", "store_id"]``).
        period_col : str
            Column containing the period identifier.
        target_period :
            Period value to investigate.
        reference_periods : sequence
            Period values used as baseline.
        aggregate : str, default ``"AVG"``
            Aggregate to apply within each (identity, period) bucket.
            Pass any DuckDB aggregate; ``"MEDIAN"`` is rewritten to
            ``quantile_cont(.., 0.5)``.

        Returns
        -------
        pandas.DataFrame with one row per matched identity:
        ``identity_cols..., m_spike, m_ref, ratio``, sorted by ratio
        descending. (``m_spike`` is the target-period aggregate;
        ``m_ref`` is the reference-period aggregate. The naming is
        kept for backward compatibility with downstream summarizers.)
        """
        src_cte, src = _resolve_source(source)
        id_cols_csv = ", ".join(identity_cols)
        ref_list = ", ".join(repr(p) if isinstance(p, str) else str(p)
                              for p in reference_periods)
        target_lit = repr(target_period) if isinstance(target_period, str) else target_period

        if aggregate.upper() == "MEDIAN":
            agg = f"quantile_cont({metric}, 0.5)"
        else:
            agg = f"{aggregate}({metric})"

        target_cte = (
            f"_target AS (SELECT {id_cols_csv}, {agg} AS m_spike "
            f"FROM {src} WHERE {period_col} = {target_lit} "
            f"GROUP BY {id_cols_csv})"
        )
        ref_cte = (
            f"_ref AS (SELECT {id_cols_csv}, {agg} AS m_ref "
            f"FROM {src} WHERE {period_col} IN ({ref_list}) "
            f"GROUP BY {id_cols_csv})"
        )
        sql = (
            _with(src_cte, target_cte, ref_cte)
            + f"SELECT s.*, r.m_ref, "
              f"s.m_spike / NULLIF(r.m_ref, 0) AS ratio "
              f"FROM _target s JOIN _ref r USING ({id_cols_csv}) "
              f"ORDER BY ratio DESC"
        )
        return self._conn.execute(sql).df()


def connect(
    *args: Any,
    memory_limit: str | None = None,
    threads: int | None = None,
    **kwargs: Any,
) -> LoopConnection:
    """Open a duckdb database and return a ``LoopConnection`` wrapper.

    Forwards ``*args`` / ``**kwargs`` to ``duckdb.connect`` unchanged.
    The two extra kwargs save the ``PRAGMA`` boilerplate that nearly
    every analysis script repeats up front:

    * ``memory_limit`` -- if given, emits ``PRAGMA memory_limit='<value>'``.
      Pass any duckdb-accepted string (e.g. ``"4GB"``).
    * ``threads`` -- if given, emits ``PRAGMA threads=<value>``.

    ```python
    con = duckloop.connect("warehouse.duckdb",
                           read_only=True,
                           memory_limit="4GB",
                           threads=4)
    ```
    """
    con = LoopConnection(_duckdb.connect(*args, **kwargs))
    if memory_limit is not None:
        con._conn.execute(f"PRAGMA memory_limit='{memory_limit}'")
    if threads is not None:
        con._conn.execute(f"PRAGMA threads={int(threads)}")
    return con
