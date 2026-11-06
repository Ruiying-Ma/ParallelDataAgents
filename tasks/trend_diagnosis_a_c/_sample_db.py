"""Per-task up-front sample database for ``trend_diagnosis_a_c``.

HARNESS-ONLY (lives under ``tasks/``, never shipped into the agent-readable
``duckloop/`` package). ``runner.setup_duckloop_variant`` dispatches here by
task name to build ``db.sample.duckdb`` before the agent runs.

Sampling method -- schema-driven, task-agnostic (it never reads the ground truth)
---------------------------------------------------------------------------------
Same sampler as trend_diagnosis_v2 (item root). trend.sql averages net_paid over the
sales of ALL three channels joined to item; keeping every sale of each sampled item
keeps the channel mix and each item's price exactly as in the full data (the injected
cause cancels only under the full data's channel / price-half proportions -- a
fixed-N-per-table sample would break that). The sampling unit is the ``item`` key:

  1. Universe sample of the item key [Quickr, Kandula et al. SIGMOD'16; correlated
     sampling, Vengerov et al. VLDB'15]: a uniform, seeded draw S of ``item`` rows --
     a FIXED number (min_rows = max_rows = N, ratio 1).
  2. Every row of every table that has a foreign key to ``item`` with that key in S
     (UNION over the table's item columns, from the TPC-DS FK edge list): store /
     catalog / web sales and returns, inventory, promotion (p_item_sk).
  3. Join-synopsis closure [Acharya et al. SIGMOD'99] from the kept rows: every row
     they reference, recursively, each FK closed separately and the rows UNIONed in
     the referenced table (customers + their current snapshots, demographics,
     households, income bands, addresses, dates, stores, ...). ``item`` may gain
     items referenced by kept rows (e.g. promotions); their own sales are not added.
  4. Every other table: the per-table rule (none at TPC-DS: all are reached).

Guarantee: for every item in S the sample holds ALL of its store sales (and every
row they reference), so every cross_sales group of that item has its exact cnt / s1
and the self-join pairs are exactly the full data's pairs for that item: trend.sql
(and any subgroup predicate on cross_sales' columns) on the sample equals the full
trend restricted to the items in S. Support scales linearly with |S|.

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

ROOT = "item"
ROOT_KEY = "i_item_sk"
METHOD = "universe(item) + join_synopsis closure"


def build(db_path, *, sample_ratio, min_rows, max_rows, logger=None, seed=0) -> str:
    """Build ``<db_path sibling>.sample`` (see module docstring) and return its path.
    The number of sampled items follows the per-table rule on ``item`` (pass
    sample_ratio=1, min_rows = max_rows = N for exactly N items); every step-4
    table uses the same rule."""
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
        # 1. universe sample of the item key.
        n = con.execute(f'SELECT count(*) FROM _dl_orig.main."{ROOT}"').fetchone()[0]
        sql, mode = common.seeded_select_sql(ROOT, "_dl_orig", n=n, min_rows=min_rows,
                                             max_rows=max_rows, sample_ratio=sample_ratio, seed=seed)
        con.execute(f"CREATE TEMP TABLE _keys AS SELECT {ROOT_KEY} AS k FROM ({sql})")
        con.execute(f'CREATE TABLE main."{ROOT}" AS SELECT * FROM _dl_orig.main."{ROOT}" '
                    f"WHERE {ROOT_KEY} IN (SELECT k FROM _keys)")
        modes[ROOT] = f"universe_{mode}"
        n_keys = con.execute("SELECT count(*) FROM _keys").fetchone()[0]
        # 2. rows of every table referencing item with ANY item FK in S.
        root_fks: dict = {}
        for child, fk, parent, _pk in edges:
            if parent == ROOT and child != ROOT:
                root_fks.setdefault(child, []).append(fk)
        for child, fks in sorted(root_fks.items()):
            cond = " OR ".join(f'"{fk}" IN (SELECT k FROM _keys)' for fk in fks)
            con.execute(f'CREATE TABLE main."{child}" AS SELECT * FROM _dl_orig.main."{child}" WHERE {cond}')
            modes[child] = "rows_of_sampled_items(" + "|".join(fks) + ")"
        # 3. union closure from the kept rows; reached tables start empty.
        cedges, reached = common.closure_edges(edges, start=set(root_fks) | {ROOT})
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
       sampled_items=n_keys, modes=modes, elapsed_s=round(time.perf_counter() - t0, 6))
    return str(out)
