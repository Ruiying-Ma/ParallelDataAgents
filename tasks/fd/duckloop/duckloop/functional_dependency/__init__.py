"""Functional-dependency task helpers for duckloop.

Defines ``search_attributes`` and its supporting code. These functions
are attached to ``LoopConnection`` by the parent package's ``__init__``.
"""

from __future__ import annotations

import re
import logging
from typing import Any

from .. import _IDENT_RE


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


def _run_fd_sweep(
    self: Any,
    col_sets: "list[tuple[str, ...]]",
    target: str,
    src_ref: str,
    prefix: str,
    bin_cols: "dict[str, int]",
    inner_metrics: str,
    extra_metrics: str,
    suffix: str,
) -> Any:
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
    self: Any,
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
) -> Any:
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
    SELECT; may reference ``ndv`` and any ``inner_metrics`` columns.

    ``sample`` — fraction of source rows to use (0 < sample ≤ 1).
    ``sample=1`` is treated identically to ``sample=None`` (no sampling).

    **2-pass optimisation** (applies when sample is None or ≥ 0.8):

    When ``suffix`` contains a ``violates_fd = False`` equivalent predicate
    or both ``ORDER BY`` and ``LIMIT``, a cheap pass-1 runs first on a 20 %
    Bernoulli sample to prune candidates before pass-2 on the full source.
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
        suffix_no_limit = _LIMIT_STRIP_RE.sub("", suffix).strip()
        p1_prefix, p1_src = _make_src_cte(s, 0.2)
        logging.info(f"Pass1...")
        pass1 = self._run_fd_sweep(
            col_sets, target, p1_src, p1_prefix,
            bin_cols, inner_metrics, extra_metrics, suffix_no_limit,
        )
        logging.info("Done.")

        p1_labels = set(pass1["determinant_cols"])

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
