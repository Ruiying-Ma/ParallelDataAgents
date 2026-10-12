"""Per-task up-front sample database for ``habitual_returner_discovery_v2``.

HARNESS-ONLY (lives under ``tasks/``, never shipped into the agent-readable
``duckloop/`` package). ``runner.setup_duckloop_variant`` dispatches here by
task name to build ``db.sample.duckdb`` before the agent runs.

Sampling method -- schema-driven, task-agnostic (it never reads the ground truth)
---------------------------------------------------------------------------------
The task's target table is ``habitual_returner_labels`` (one row per customer), so
the sampling unit is its entity, ``customer`` (as fd_hard samples the table holding
its target column, ``store_sales``):

  1. Universe sample of the customer key [Quickr, Kandula et al. SIGMOD'16;
     correlated sampling, Vengerov et al. VLDB'15]: a uniform, seeded draw S of
     ``customer`` rows -- a FIXED number (min_rows = max_rows = N, ratio 1), not
     stratified by label.
  2. Every row of every table that has a foreign key to ``customer`` with ANY of
     those keys in S (UNION over the table's customer columns, taken from the
     TPC-DS FK edge list -- e.g. catalog_sales bill OR ship customer, catalog_returns
     refunded OR returning customer, web_page.wp_customer_sk, and the label table's
     customer_sk).
  3. Join-synopsis closure [Acharya et al. SIGMOD'99] from the kept rows: every row
     they reference, recursively, each FK closed separately and the rows UNIONed in
     the referenced table (role-playing dimensions such as date_dim keep sale and
     return dates). Tables reached here hold only referenced rows (``customer`` may
     gain non-S customers referenced by kept rows; their own activity is not added,
     and they have no label row).
  4. Every other table (here: inventory): the per-table rule, no closure.

Guarantee: for any customer c in S and any query anchored on c whose every event
row mentions c in some customer column, the sample gives the same result as the
full data (each table of the sample is a subset of the full table, and every such
row is kept by step 2; the rows it references are kept by step 3). The v2 ground
truth is such a query (r1.sr_customer_sk = s2.cs_bill_customer_sk = c, r2 is a
return of c's order with cr_refunded_customer_sk = c, s3.ws_bill_customer_sk = c),
so its coverage and purity on the sample equal the full data's (1.0).

Deterministic: ``hash(xor(hash(rowid), mix(table, setting, seed)))`` (see
_sample_db_common.seeded_select_sql); primary seed 0, replica i seed i.
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # tasks/ on path
import _sample_db_common as common  # noqa: E402

ROOT = "customer"
METHOD = "universe(customer) + join_synopsis closure"


def build(db_path, *, sample_ratio, min_rows, max_rows, logger=None, seed=0,
          _customer_columns="all") -> str:
    """Build ``<db_path sibling>.sample`` (see module docstring) and return its path.
    The number of sampled customers follows the per-table rule on ``customer``
    (pass sample_ratio=1, min_rows = max_rows = N for exactly N customers);
    every step-4 table uses the same rule. ``_customer_columns="owner"`` (testing
    only) keeps rows by each table's owner customer column instead of the union."""
    if not (0 < sample_ratio <= 1):
        raise ValueError(f"sample_ratio must be in (0, 1], got {sample_ratio!r}.")
    if not (0 <= min_rows <= max_rows):
        raise ValueError(f"need 0 <= min_rows <= max_rows, got {min_rows!r}, {max_rows!r}.")
    src = Path(db_path)
    if not src.exists():
        raise FileNotFoundError(f"original database not found: {src}")
    out = common.sample_db_path(src)
    if out.resolve() == src.resolve():
        raise ValueError(f"refusing to sample {src} onto itself.")
    for p in (out, Path(str(out) + ".wal")):
        if p.exists():
            os.remove(p)

    def ev(name, **fields):
        if logger is not None:
            logger.event(name, **fields)

    t0 = time.perf_counter()
    ev("materialize_start", kind="sample_db", original_db=str(src), sample_db=str(out),
       method=METHOD, seed=seed, min_rows=min_rows, max_rows=max_rows, sample_ratio=sample_ratio)
    con = duckdb.connect(str(out))
    try:
        con.execute(f"ATTACH '{src}' AS _dl_orig (READ_ONLY)")
        tables = common._list_tables(con, "_dl_orig")
        if ROOT not in tables:
            raise ValueError(f"{src} lacks {ROOT}")
        edges = common._applicable_edges(con, common.TPCDS_FK_EDGES)
        modes = {}
        # 1. universe sample of the customer key.
        n = con.execute(f'SELECT count(*) FROM _dl_orig.main."{ROOT}"').fetchone()[0]
        sql, mode = common.seeded_select_sql(ROOT, "_dl_orig", n=n, min_rows=min_rows,
                                             max_rows=max_rows, sample_ratio=sample_ratio, seed=seed)
        con.execute(f"CREATE TEMP TABLE _keys AS SELECT c_customer_sk AS k FROM ({sql})")
        con.execute(f'CREATE TABLE main."{ROOT}" AS SELECT * FROM _dl_orig.main."{ROOT}" '
                    f"WHERE c_customer_sk IN (SELECT k FROM _keys)")
        modes[ROOT] = f"universe_{mode}"
        n_keys = con.execute("SELECT count(*) FROM _keys").fetchone()[0]
        # 2. rows of every table referencing customer with ANY customer FK in S.
        cust_fks: dict = {}
        for child, fk, parent, _pk in edges:
            if parent == ROOT and child != ROOT:
                cust_fks.setdefault(child, []).append(fk)
        if _customer_columns == "owner":
            owner = {"store_sales": "ss_customer_sk", "store_returns": "sr_customer_sk",
                     "catalog_sales": "cs_bill_customer_sk",
                     "catalog_returns": "cr_refunded_customer_sk",
                     "web_sales": "ws_bill_customer_sk", "web_returns": "wr_refunded_customer_sk"}
            cust_fks = {t: [owner[t]] if t in owner else fks for t, fks in cust_fks.items()}
        for child, fks in sorted(cust_fks.items()):
            cond = " OR ".join(f'"{fk}" IN (SELECT k FROM _keys)' for fk in fks)
            con.execute(f'CREATE TABLE main."{child}" AS SELECT * FROM _dl_orig.main."{child}" WHERE {cond}')
            modes[child] = "rows_of_sampled_customers(" + "|".join(fks) + ")"
        # 3. union closure from the kept rows; reached tables start empty.
        cedges, reached = common.closure_edges(edges, start=set(cust_fks) | {ROOT})
        for t in tables:
            if t in reached and t not in modes:
                con.execute(f'CREATE TABLE main."{t}" AS SELECT * FROM _dl_orig.main."{t}" LIMIT 0')
                modes[t] = "closure"
        added = common._fk_close_conn(con, "_dl_orig", cedges)
        ev("fk_close_end", kind="fk_close", n_edges=len(cedges), by_table=added)
        # 4. everything else: per-table rule, no closure.
        for t in tables:
            if t not in modes:
                n = con.execute(f'SELECT count(*) FROM _dl_orig.main."{t}"').fetchone()[0]
                sql, mode = common.seeded_select_sql(t, "_dl_orig", n=n, min_rows=min_rows,
                                                     max_rows=max_rows, sample_ratio=sample_ratio,
                                                     seed=seed)
                con.execute(f'CREATE TABLE main."{t}" AS {sql}')
                modes[t] = mode
        con.execute("DROP TABLE _keys")
        con.execute("DETACH _dl_orig")
    finally:
        con.close()
    common.write_sizes_sidecar(str(out), str(src), logger=logger)
    ev("materialize_end", kind="sample_db", sample_db=str(out), method=METHOD,
       sampled_customers=n_keys, modes=modes, elapsed_s=round(time.perf_counter() - t0, 6))
    return str(out)
