"""Shared engine for building a stratified, foreign-key-preserving sample of a
whole DuckDB database, up front.

HARNESS-ONLY. This module is imported by the per-task builders under
``tasks/<task>/_sample_db.py`` and by the harness (``runner.setup_duckloop_variant``).
It is deliberately NOT part of the agent-readable ``duckloop/`` package: the
per-task builders that import it may encode task ground-truth (e.g. which fact
tables carry the planted signal, or a multi-hop chain), so none of this may be
shipped to the agent.

The sample is a *stratified* per-table sample of every table in the original's
``main`` schema, run ONCE before the agent starts. Given an original database
file (e.g. ``db.duckdb``) it produces a sibling ``<stem>.sample<suffix>``
(``db.duckdb`` -> ``db.sample.duckdb``).

Stratified sampling — each table is sampled independently, so every table
(stratum) keeps its own representation regardless of how large the others
are. For a table of ``n`` rows, given ``min_rows``, ``max_rows`` and
``sample_ratio``:

  1. ``n <= min_rows``            — copy the table whole (no sampling); a
                                    tiny table stays intact.
  2. ``n * sample_ratio < min_rows`` — reservoir-sample exactly ``min_rows``
                                    rows (the ratio would draw too few, so
                                    floor it; ``n > min_rows`` here so the
                                    rows exist).
  3. ``n * sample_ratio < max_rows`` — Bernoulli-sample at ``sample_ratio``
                                    (~``n * sample_ratio`` rows).
  4. ``n * sample_ratio >= max_rows`` — reservoir-sample exactly
                                    ``max_rows`` rows (the ratio would draw
                                    too many, so cap it).

Equal-fraction override (``equal_frac_tables``)
-----------------------------------------------
A table listed in ``equal_frac_tables`` bypasses the ``max_rows`` cap and is
Bernoulli-sampled at exactly ``sample_ratio`` (unless it is ``<= min_rows``,
which is still copied whole). This matters when a planted signal's fixed shift
±T straddles several fact tables (e.g. gender_spending's XOR: the ``store_sales``
half vs the ``catalog_sales``/``web_sales`` half): a fixed ROW-COUNT cap samples
differently-sized tables at *different fractions*, leaving a ``T·Δfraction``
residue that leaks into the 1-way marginals. Sampling every such table at the
*same* fraction keeps the ±T cancellation intact (residual is only noise).
"""
from __future__ import annotations

import json
import os
import re
import time
from pathlib import Path

import duckdb


# The suffix inserted before the file extension to name the sample db.
_SAMPLE_MARKER = ".sample"


def sizes_sidecar_path(sample_db):
    """Path of the exact-row-count sidecar written beside a sample database.

    ``db.sample.duckdb`` -> ``db.sample.duckdb.sizes.json``. The sidecar caches
    the true ``COUNT(*)`` of every table in BOTH the full and the sample database
    (computed once, at build time), so the loop's full-data time estimator can
    scale by exact row counts instead of DuckDB's rough/unstable
    ``estimated_size``. Must travel with the sample db if it is relocated."""
    return Path(str(sample_db) + ".sizes.json")


def _type_width_bytes(con, table, col, data_type):
    """In-memory byte width of one column, for the plan-cost time estimator.

    Fixed-width types map to their storage size; variable-width strings use the
    average encoded length measured on the sample (+2 for the length prefix)."""
    d = (data_type or "").upper()
    if d.startswith("DECIMAL"):
        nums = re.findall(r"\d+", d)
        p = int(nums[0]) if nums else 18
        return 2 if p <= 4 else 4 if p <= 9 else 8 if p <= 18 else 16
    if "HUGEINT" in d:
        return 16
    if "BIGINT" in d or "DOUBLE" in d or "TIMESTAMP" in d or "TIME" in d:
        return 8
    if "DATE" in d:
        return 4
    if "SMALLINT" in d:
        return 2
    if "TINYINT" in d or "BOOL" in d:
        return 1
    if "INT" in d:
        return 4
    if "CHAR" in d or "VARCHAR" in d or "STRING" in d or "TEXT" in d:
        try:
            avg = con.execute(
                f'SELECT ceil(coalesce(avg(length("{col}")), 1)) FROM main."{table}"'
            ).fetchone()[0]
        except Exception:
            avg = 8
        return int(avg or 1) + 2
    return 8


def _column_stats(con, tables):
    """Per-column NDV (full + sample) and byte width for every table.

    NDV is one ``approx_count_distinct`` scan per table over all columns (run on
    both the attached original ``_dl_orig`` and the freshly built sample). Widths
    are derived from the schema. Consumed by the wrap variant's plan-cost time
    estimator (``tf = ts * Ef/Es``) via the sizes sidecar."""
    full_ndv, sample_ndv, width = {}, {}, {}
    for t in tables:
        cols = [
            r[0]
            for r in con.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema='main' AND table_name=? ORDER BY ordinal_position",
                [t],
            ).fetchall()
        ]
        if not cols:
            continue
        proj = ", ".join(f'approx_count_distinct("{c}")' for c in cols)
        try:
            fr = con.execute(f'SELECT {proj} FROM _dl_orig.main."{t}"').fetchone()
            sr = con.execute(f'SELECT {proj} FROM main."{t}"').fetchone()
        except Exception:
            continue
        full_ndv[t] = {c: int(v or 0) for c, v in zip(cols, fr)}
        sample_ndv[t] = {c: int(v or 0) for c, v in zip(cols, sr)}
        types = {
            r[0]: r[1]
            for r in con.execute(
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_schema='main' AND table_name=?",
                [t],
            ).fetchall()
        }
        width[t] = {c: _type_width_bytes(con, t, c, types.get(c)) for c in cols}
    return full_ndv, sample_ndv, width


# ── foreign-key graph (child.fk -> parent.pk) ────────────────────────────
# Parent table -> its primary/surrogate key column.
_PK = {
    "date_dim": "d_date_sk", "time_dim": "t_time_sk", "item": "i_item_sk",
    "customer": "c_customer_sk", "customer_demographics": "cd_demo_sk",
    "household_demographics": "hd_demo_sk", "customer_address": "ca_address_sk",
    "store": "s_store_sk", "promotion": "p_promo_sk", "income_band": "ib_income_band_sk",
    "call_center": "cc_call_center_sk", "catalog_page": "cp_catalog_page_sk",
    "ship_mode": "sm_ship_mode_sk", "warehouse": "w_warehouse_sk", "reason": "r_reason_sk",
    "web_page": "wp_web_page_sk", "web_site": "web_site_sk",
}
# (child_table, fk_column, parent_table) — parent pk taken from _PK.
_CHILD_FK = [
    # store_sales
    ("store_sales", "ss_sold_date_sk", "date_dim"), ("store_sales", "ss_sold_time_sk", "time_dim"),
    ("store_sales", "ss_item_sk", "item"), ("store_sales", "ss_customer_sk", "customer"),
    ("store_sales", "ss_cdemo_sk", "customer_demographics"), ("store_sales", "ss_hdemo_sk", "household_demographics"),
    ("store_sales", "ss_addr_sk", "customer_address"), ("store_sales", "ss_store_sk", "store"),
    ("store_sales", "ss_promo_sk", "promotion"),
    # store_returns
    ("store_returns", "sr_returned_date_sk", "date_dim"), ("store_returns", "sr_return_time_sk", "time_dim"),
    ("store_returns", "sr_item_sk", "item"), ("store_returns", "sr_customer_sk", "customer"),
    ("store_returns", "sr_cdemo_sk", "customer_demographics"), ("store_returns", "sr_hdemo_sk", "household_demographics"),
    ("store_returns", "sr_addr_sk", "customer_address"), ("store_returns", "sr_store_sk", "store"),
    ("store_returns", "sr_reason_sk", "reason"),
    # catalog_sales
    ("catalog_sales", "cs_sold_date_sk", "date_dim"), ("catalog_sales", "cs_sold_time_sk", "time_dim"),
    ("catalog_sales", "cs_ship_date_sk", "date_dim"), ("catalog_sales", "cs_bill_customer_sk", "customer"),
    ("catalog_sales", "cs_bill_cdemo_sk", "customer_demographics"), ("catalog_sales", "cs_bill_hdemo_sk", "household_demographics"),
    ("catalog_sales", "cs_bill_addr_sk", "customer_address"), ("catalog_sales", "cs_ship_customer_sk", "customer"),
    ("catalog_sales", "cs_ship_cdemo_sk", "customer_demographics"), ("catalog_sales", "cs_ship_hdemo_sk", "household_demographics"),
    ("catalog_sales", "cs_ship_addr_sk", "customer_address"), ("catalog_sales", "cs_call_center_sk", "call_center"),
    ("catalog_sales", "cs_catalog_page_sk", "catalog_page"), ("catalog_sales", "cs_ship_mode_sk", "ship_mode"),
    ("catalog_sales", "cs_warehouse_sk", "warehouse"), ("catalog_sales", "cs_item_sk", "item"),
    ("catalog_sales", "cs_promo_sk", "promotion"),
    # catalog_returns
    ("catalog_returns", "cr_returned_date_sk", "date_dim"), ("catalog_returns", "cr_returned_time_sk", "time_dim"),
    ("catalog_returns", "cr_item_sk", "item"), ("catalog_returns", "cr_refunded_customer_sk", "customer"),
    ("catalog_returns", "cr_refunded_cdemo_sk", "customer_demographics"), ("catalog_returns", "cr_refunded_hdemo_sk", "household_demographics"),
    ("catalog_returns", "cr_refunded_addr_sk", "customer_address"), ("catalog_returns", "cr_returning_customer_sk", "customer"),
    ("catalog_returns", "cr_returning_cdemo_sk", "customer_demographics"), ("catalog_returns", "cr_returning_hdemo_sk", "household_demographics"),
    ("catalog_returns", "cr_returning_addr_sk", "customer_address"), ("catalog_returns", "cr_call_center_sk", "call_center"),
    ("catalog_returns", "cr_catalog_page_sk", "catalog_page"), ("catalog_returns", "cr_ship_mode_sk", "ship_mode"),
    ("catalog_returns", "cr_warehouse_sk", "warehouse"), ("catalog_returns", "cr_reason_sk", "reason"),
    # web_sales
    ("web_sales", "ws_sold_date_sk", "date_dim"), ("web_sales", "ws_sold_time_sk", "time_dim"),
    ("web_sales", "ws_ship_date_sk", "date_dim"), ("web_sales", "ws_item_sk", "item"),
    ("web_sales", "ws_bill_customer_sk", "customer"), ("web_sales", "ws_bill_cdemo_sk", "customer_demographics"),
    ("web_sales", "ws_bill_hdemo_sk", "household_demographics"), ("web_sales", "ws_bill_addr_sk", "customer_address"),
    ("web_sales", "ws_ship_customer_sk", "customer"), ("web_sales", "ws_ship_cdemo_sk", "customer_demographics"),
    ("web_sales", "ws_ship_hdemo_sk", "household_demographics"), ("web_sales", "ws_ship_addr_sk", "customer_address"),
    ("web_sales", "ws_web_page_sk", "web_page"), ("web_sales", "ws_web_site_sk", "web_site"),
    ("web_sales", "ws_ship_mode_sk", "ship_mode"), ("web_sales", "ws_warehouse_sk", "warehouse"),
    ("web_sales", "ws_promo_sk", "promotion"),
    # web_returns
    ("web_returns", "wr_returned_date_sk", "date_dim"), ("web_returns", "wr_returned_time_sk", "time_dim"),
    ("web_returns", "wr_item_sk", "item"), ("web_returns", "wr_refunded_customer_sk", "customer"),
    ("web_returns", "wr_refunded_cdemo_sk", "customer_demographics"), ("web_returns", "wr_refunded_hdemo_sk", "household_demographics"),
    ("web_returns", "wr_refunded_addr_sk", "customer_address"), ("web_returns", "wr_returning_customer_sk", "customer"),
    ("web_returns", "wr_returning_cdemo_sk", "customer_demographics"), ("web_returns", "wr_returning_hdemo_sk", "household_demographics"),
    ("web_returns", "wr_returning_addr_sk", "customer_address"), ("web_returns", "wr_web_page_sk", "web_page"),
    ("web_returns", "wr_reason_sk", "reason"),
    # inventory
    ("inventory", "inv_date_sk", "date_dim"), ("inventory", "inv_item_sk", "item"),
    ("inventory", "inv_warehouse_sk", "warehouse"),
    # dimension -> dimension
    ("household_demographics", "hd_income_band_sk", "income_band"),
    ("customer", "c_current_cdemo_sk", "customer_demographics"), ("customer", "c_current_hdemo_sk", "household_demographics"),
    ("customer", "c_current_addr_sk", "customer_address"), ("customer", "c_first_shipto_date_sk", "date_dim"),
    ("customer", "c_first_sales_date_sk", "date_dim"), ("customer", "c_last_review_date_sk", "date_dim"),
    ("store", "s_closed_date_sk", "date_dim"),
    ("call_center", "cc_closed_date_sk", "date_dim"), ("call_center", "cc_open_date_sk", "date_dim"),
    ("catalog_page", "cp_start_date_sk", "date_dim"), ("catalog_page", "cp_end_date_sk", "date_dim"),
    ("promotion", "p_start_date_sk", "date_dim"), ("promotion", "p_end_date_sk", "date_dim"),
    ("promotion", "p_item_sk", "item"),
    ("web_page", "wp_creation_date_sk", "date_dim"), ("web_page", "wp_access_date_sk", "date_dim"),
    ("web_page", "wp_customer_sk", "customer"),
    ("web_site", "web_open_date_sk", "date_dim"), ("web_site", "web_close_date_sk", "date_dim"),
    # ── task-specific injected tables ────────────────────────────────────────
    # habitual_returner_discovery injects a per-customer label table
    # (habitual_returner_labels.customer_sk -> customer.c_customer_sk) via its
    # run.py. Other tasks' databases don't have this table, so _applicable_edges
    # skips this edge automatically for them.
    ("habitual_returner_labels", "customer_sk", "customer"),
]
# Canonical edge form used throughout: (child, fk_col, parent, parent_pk).
TPCDS_FK_EDGES = [(c, fk, p, _PK[p]) for (c, fk, p) in _CHILD_FK]


def sample_db_path(original_db):
    """Derive the sample database path for ``original_db``.

    ``db.duckdb`` -> ``db.sample.duckdb``; ``/data/foo.db`` ->
    ``/data/foo.sample.db``. If ``original_db`` already carries the
    ``.sample`` marker it is returned unchanged (it is already a sample).
    """
    p = Path(original_db)
    if p.stem.endswith(_SAMPLE_MARKER):
        return p
    return p.with_name(p.stem + _SAMPLE_MARKER + p.suffix)


def _list_tables(con, db_alias):
    """Base-table names in ``db_alias``'s ``main`` schema (no views)."""
    rows = con.execute(
        "SELECT table_name FROM duckdb_tables() "
        "WHERE database_name = ? AND schema_name = 'main' "
        "ORDER BY table_name",
        [db_alias],
    ).fetchall()
    return [r[0] for r in rows]


def _sample_one_table(con, table, n, min_rows, max_rows, sample_ratio, equal_frac=False):
    """Create ``main.<table>`` in the sample db from ``_dl_orig.main.<table>``
    following the four-way stratified rule. When ``equal_frac`` is set the
    ``max_rows`` cap is bypassed and the table is Bernoulli-sampled at exactly
    ``sample_ratio`` (still copied whole when ``n <= min_rows``). Returns the
    sampling ``mode`` (``"copy"`` | ``"min"`` | ``"ratio"`` | ``"max"`` |
    ``"equal_frac"``)."""
    src = f'_dl_orig.main."{table}"'
    dst = f'main."{table}"'
    if n <= min_rows:
        con.execute(f"CREATE TABLE {dst} AS SELECT * FROM {src}")
        return "copy"
    if equal_frac:
        # Uniform fraction, no row-count cap: keeps a straddling ±T signal's
        # cancellation intact across differently-sized tables (see module doc).
        pct = sample_ratio * 100
        con.execute(
            f"CREATE TABLE {dst} AS SELECT * FROM {src} "
            f"USING SAMPLE {pct:g} PERCENT (bernoulli)"
        )
        return "equal_frac"
    if n * sample_ratio < min_rows:
        con.execute(
            f"CREATE TABLE {dst} AS SELECT * FROM {src} "
            f"USING SAMPLE {int(min_rows)} ROWS"
        )
        return "min"
    if n * sample_ratio < max_rows:
        pct = sample_ratio * 100
        con.execute(
            f"CREATE TABLE {dst} AS SELECT * FROM {src} "
            f"USING SAMPLE {pct:g} PERCENT (bernoulli)"
        )
        return "ratio"
    con.execute(
        f"CREATE TABLE {dst} AS SELECT * FROM {src} "
        f"USING SAMPLE {int(max_rows)} ROWS"
    )
    return "max"


def _applicable_edges(con, edges):
    """Keep only edges whose child+parent tables and fk+pk columns all exist in
    the (sample) database's ``main`` schema — so a custom/partial schema won't
    crash."""
    tables = {r[0] for r in con.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema='main'").fetchall()}
    cols = {}

    def colset(t):
        if t not in cols:
            cols[t] = {r[0] for r in con.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema='main' AND table_name=?", [t]).fetchall()}
        return cols[t]

    out = []
    for (child, fk, parent, pk) in edges:
        if child in tables and parent in tables and fk in colset(child) and pk in colset(parent):
            out.append((child, fk, parent, pk))
    return out


def _fk_close_conn(con, source_alias, edges, max_iters=25):
    """Transitively add to ``main.<parent>`` every parent row referenced by a
    sampled child row, drawing full parent rows from ``<source_alias>.main``.
    Iterates to a fixpoint (handles snowflake chains). ``edges`` must already be
    filtered to applicable ones. Returns {parent_table: rows_added}."""
    added = {}
    for _ in range(max_iters):
        changed = 0
        for (child, fk, parent, pk) in edges:
            before = con.execute(f'SELECT count(*) FROM main."{parent}"').fetchone()[0]
            con.execute(f'''
                INSERT INTO main."{parent}"
                SELECT s.* FROM {source_alias}.main."{parent}" s
                WHERE s."{pk}" IN (SELECT DISTINCT "{fk}" FROM main."{child}" WHERE "{fk}" IS NOT NULL)
                  AND NOT EXISTS (SELECT 1 FROM main."{parent}" e WHERE e."{pk}" = s."{pk}")
            ''')
            d = con.execute(f'SELECT count(*) FROM main."{parent}"').fetchone()[0] - before
            if d:
                changed += d
                added[parent] = added.get(parent, 0) + d
        if changed == 0:
            break
    else:
        raise RuntimeError(f"FK closure did not converge in {max_iters} iterations")
    return added


def build_sample_db(
    original_db="db.duckdb",
    *,
    min_rows,
    max_rows,
    sample_ratio,
    sample_db=None,
    fk_preserve=True,
    fk_edges=None,
    equal_frac_tables=None,
    logger=None,
):
    """Build a stratified sample database of ``original_db`` and return the
    sample database path (as a string).

    Parameters
    ----------
    original_db : str
        Path to the original DuckDB database file.
    min_rows : int
        Tables with ``<= min_rows`` rows are copied whole (no sampling).
    max_rows : int
        Upper bound on the sampled row count of any one table; a table
        whose ``n * sample_ratio`` would exceed this is capped to exactly
        ``max_rows`` rows. Ignored for tables in ``equal_frac_tables``.
    sample_ratio : float
        Bernoulli sampling fraction (``0 < sample_ratio <= 1``) used for
        tables between the ``min_rows`` and ``max_rows`` regimes (and for
        every table in ``equal_frac_tables``).
    sample_db : str, optional
        Explicit output path; defaults to the ``<stem>.sample<suffix>``
        sibling of ``original_db``.
    fk_preserve : bool, default True
        After sampling, transitively add back every parent row referenced by a
        sampled child row so foreign-key joins stay intact (see module docstring).
    fk_edges : list, optional
        Foreign-key graph as ``(child, fk_col, parent, parent_pk)`` tuples.
        Defaults to the graph ``TPCDS_FK_EDGES``; edges that don't apply
        to the actual schema are skipped.
    equal_frac_tables : collection of str, optional
        Tables to sample at exactly ``sample_ratio`` (uniform Bernoulli), NOT
        subject to the ``max_rows`` cap — use for the fact tables across which a
        planted ±T signal must cancel (see module docstring). The ``min_rows``
        copy-whole guard still applies (moot for large fact tables). Default: none.
    logger : optional
        A ``_log.LoopLog``-like object with an ``event(name, **fields)``
        method. Default ``None`` disables logging.
    """
    if not (0 < sample_ratio <= 1):
        raise ValueError(
            f"sample_ratio must be in (0, 1], got {sample_ratio!r}."
        )
    if min_rows < 0 or max_rows <= 0:
        raise ValueError(
            f"min_rows must be >= 0 and max_rows > 0, got "
            f"min_rows={min_rows!r}, max_rows={max_rows!r}."
        )

    equal_frac_tables = set(equal_frac_tables or ())

    original_db = Path(original_db)
    if not original_db.exists():
        raise FileNotFoundError(f"original database not found: {original_db}")

    out = Path(sample_db) if sample_db is not None else sample_db_path(original_db)
    if out.resolve() == original_db.resolve():
        raise ValueError(
            f"refusing to sample {original_db} onto itself ({out}); pass a "
            f"distinct sample_db path."
        )
    # Fresh build: drop any stale sample so table sets never mix.
    if out.exists():
        os.remove(out)

    def ev(name, **fields):
        if logger is not None:
            logger.event(name, **fields)

    ev(
        "materialize_start",
        kind="sample_db",
        original_db=str(original_db),
        sample_db=str(out),
        min_rows=min_rows,
        max_rows=max_rows,
        sample_ratio=sample_ratio,
        fk_preserve=fk_preserve,
        equal_frac_tables=sorted(equal_frac_tables),
    )
    t0 = time.perf_counter()

    full_sizes = {}
    con = duckdb.connect(str(out))
    try:
        con.execute(f"ATTACH '{original_db}' AS _dl_orig (READ_ONLY)")
        tables = _list_tables(con, "_dl_orig")
        for table in tables:
            n = con.execute(f'SELECT count(*) FROM _dl_orig.main."{table}"').fetchone()[0]
            full_sizes[table] = n
            ev("materialize_start", kind="sample_table", table=table, orig_rows=n)
            mode = _sample_one_table(
                con, table, n, min_rows, max_rows, sample_ratio,
                equal_frac=table in equal_frac_tables,
            )
            sampled = con.execute(f'SELECT count(*) FROM main."{table}"').fetchone()[0]
            ev(
                "materialize_end",
                kind="sample_table",
                table=table,
                orig_rows=n,
                sampled_rows=sampled,
                mode=mode,
            )

        # Foreign-key closure: repair joins broken by independent per-table
        # sampling by pulling back every referenced parent row (fixpoint).
        if fk_preserve:
            edges = _applicable_edges(con, fk_edges if fk_edges is not None else TPCDS_FK_EDGES)
            ev("fk_close_start", kind="fk_close", n_edges=len(edges))
            tc = time.perf_counter()
            added = _fk_close_conn(con, "_dl_orig", edges)
            ev(
                "fk_close_end",
                kind="fk_close",
                n_edges=len(edges),
                rows_added=sum(added.values()),
                by_table=added,
                elapsed_s=round(time.perf_counter() - tc, 6),
            )

        # Exact final row counts (post FK-closure) of every table in BOTH the
        # sample and the full db, cached beside the sample so the loop estimator
        # can scale by true COUNT(*) instead of the rough ``estimated_size``.
        sample_sizes = {
            t: con.execute(f'SELECT count(*) FROM main."{t}"').fetchone()[0]
            for t in tables
        }
        # Per-column NDV + width, so the wrap variant's plan-cost estimator can
        # size hash-aggregate group counts (min(∏NDV, input)) and spill state.
        full_ndv, sample_ndv, width = _column_stats(con, tables)
        sizes_sidecar_path(out).write_text(
            json.dumps(
                {
                    "full": full_sizes,
                    "sample": sample_sizes,
                    "full_ndv": full_ndv,
                    "sample_ndv": sample_ndv,
                    "width": width,
                }
            )
        )
        ev("materialize_end", kind="sample_sizes", n_tables=len(tables))

        con.execute("DETACH _dl_orig")
    finally:
        con.close()

    dur = time.perf_counter() - t0
    ev(
        "materialize_end",
        kind="sample_db",
        original_db=str(original_db),
        sample_db=str(out),
        n_tables=len(tables),
        elapsed_s=round(dur, 6),
    )
    return str(out)


def write_sizes_sidecar(sample_db, source_db, logger=None):
    """Write the ``<sample_db>.sizes.json`` sidecar for an ALREADY-built sample
    database — the SAME payload ``build_sample_db`` caches inline (exact per-table
    ``COUNT(*)`` in both the full and sample db, plus per-column NDV + byte width).

    For task-specific samplers that build the sample THEMSELVES (bypassing
    ``build_sample_db`` — e.g. the customer-level habitual_returner sampler) and
    still need the wrap variant's plan-cost time estimator, which returns ``n/a``
    with no sidecar. Tables are taken from the source's ``main`` schema (the sample
    carries the same set, some possibly empty); counts/NDV are read from each side.
    Returns the sidecar path."""
    sample_db, source_db = str(sample_db), str(source_db)
    con = duckdb.connect(sample_db)
    try:
        con.execute(f"ATTACH '{source_db}' AS _dl_orig (READ_ONLY)")
        tables = _list_tables(con, "_dl_orig")
        full_sizes = {
            t: con.execute(f'SELECT count(*) FROM _dl_orig.main."{t}"').fetchone()[0]
            for t in tables
        }
        sample_sizes = {
            t: con.execute(f'SELECT count(*) FROM main."{t}"').fetchone()[0]
            for t in tables
        }
        full_ndv, sample_ndv, width = _column_stats(con, tables)
        con.execute("DETACH _dl_orig")
    finally:
        con.close()
    path = sizes_sidecar_path(sample_db)
    path.write_text(
        json.dumps(
            {
                "full": full_sizes,
                "sample": sample_sizes,
                "full_ndv": full_ndv,
                "sample_ndv": sample_ndv,
                "width": width,
            }
        )
    )
    if logger is not None:
        logger.event("materialize_end", kind="sample_sizes", n_tables=len(tables))
    return path


def fk_close(sample_db, source_db, edges=None, max_iters=25):
    """Standalone foreign-key closure on an already-built sample database.

    Adds every parent row referenced by a sampled child row, drawing full parent
    rows from ``source_db``. Useful for repairing / testing a sample built with
    ``fk_preserve=False``, or after a task-specific post-build repair adds new
    child rows. Returns {parent_table: rows_added}."""
    con = duckdb.connect(str(sample_db))
    try:
        con.execute(f"ATTACH '{source_db}' AS _dl_src (READ_ONLY)")
        edges = _applicable_edges(con, edges if edges is not None else TPCDS_FK_EDGES)
        added = _fk_close_conn(con, "_dl_src", edges, max_iters)
        con.execute("DETACH _dl_src")
    finally:
        con.close()
    return added


def dangling_counts(sample_db, edges=None):
    """{(child, fk, parent): count} of child rows whose non-null FK has no parent
    in the sample. Empty dict == referential integrity holds. Verification helper."""
    con = duckdb.connect(str(sample_db), read_only=True)
    try:
        res = {}
        for (child, fk, parent, pk) in _applicable_edges(
                con, edges if edges is not None else TPCDS_FK_EDGES):
            n = con.execute(f'''
                SELECT count(*) FROM main."{child}" c
                WHERE c."{fk}" IS NOT NULL
                  AND NOT EXISTS (SELECT 1 FROM main."{parent}" p WHERE p."{pk}" = c."{fk}")
            ''').fetchone()[0]
            if n:
                res[(child, fk, parent)] = n
    finally:
        con.close()
    return res


# ── seeded selection + closure helpers (shared by the join-synopsis-style
#    task samplers: fd_hard m1, habitual_returner_discovery_v2) ──────────────────
_HASH_SPACE = 2 ** 64  # DuckDB hash() is a UBIGINT


def seeded_select_sql(table, source_alias, key_expr="rowid", *, n, min_rows, max_rows,
                      sample_ratio, seed):
    """``(SELECT ...)`` choosing rows of ``<source_alias>.main.<table>`` by the
    per-table rule (all rows if n <= min_rows; the min_rows / max_rows lowest hashes;
    else Bernoulli at sample_ratio), deterministically by
    ``hash(xor(hash(<key_expr>), mix))`` with ``mix`` = 64-bit BLAKE2b of (table,
    setting, seed): a full re-mix, so different seeds / tables / settings draw
    independently. Returns ``(sql, mode)``. Same selection as tasks/fd_hard/_sample_db.py."""
    import hashlib
    tag = f"{table}|{float(sample_ratio):.6g}|{int(min_rows)}|{int(max_rows)}|{int(seed)}"
    mix = int.from_bytes(hashlib.blake2b(tag.encode(), digest_size=8).digest(), "big")
    key = f"hash(xor(hash({key_expr}), {mix}::UBIGINT))"
    src = f'{source_alias}.main."{table}"'
    if n <= min_rows:
        return f"SELECT * FROM {src}", "copy"
    if n * sample_ratio < min_rows:
        return f"SELECT * FROM {src} ORDER BY {key} LIMIT {int(min_rows)}", "min"
    if n * sample_ratio < max_rows:
        thr = min(int(sample_ratio * _HASH_SPACE), _HASH_SPACE - 1)
        return f"SELECT * FROM {src} WHERE {key} < {thr}::UBIGINT", "ratio"
    return f"SELECT * FROM {src} ORDER BY {key} LIMIT {int(max_rows)}", "max"


def closure_edges(edges, start):
    """FK edges reachable (child -> parent, transitively) from the tables in
    ``start``, and the set of tables they reach (``start`` included)."""
    reach, used = set(start), []
    while True:
        new = [e for e in edges if e[0] in reach and e not in used]
        if not new:
            return used, reach
        for e in new:
            used.append(e)
            reach.add(e[2])
