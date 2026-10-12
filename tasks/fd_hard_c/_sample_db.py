"""Per-task up-front sample database for ``fd_hard``.

HARNESS-ONLY (lives under ``tasks/``, never shipped into the agent-readable
``duckloop/`` package). ``runner.setup_duckloop_variant`` dispatches here by
task name to build ``db.sample.duckdb`` before the agent runs.

fd_hard plants a functional dependency X -> ``ss_visit_segment`` in
``store_sales``; candidate determinants are attributes of a sale's row in

    store_sales LEFT JOIN <every table it references, recursively>
                LEFT JOIN store_returns ON (ticket_number, item_sk)
                LEFT JOIN <every table that return references, recursively>

An FD that holds on a set of rows holds on any subset of them, so the sample is
SOUND for this query shape iff every joined row of the sample equals the same
sale's joined row on the full data (no referenced row missing -> no NULL
introduced by a LEFT JOIN).

Sampling method -- join synopsis (Acharya, Gibbons, Poosala, Ramaswamy, SIGMOD
1999) of the view  E = store_sales LEFT JOIN store_returns  (a 1:1 join on the
two tables' shared primary key (ticket_number, item_sk), so E has one row per
sale line; E's foreign keys are the union of both tables'):

  1. store_sales: uniform random sample with the per-table rule
     (``_sample_db_common._sample_one_table``: copy / min_rows / Bernoulli at
     ``sample_ratio`` / max_rows).
  2. store_returns: every return of a sampled sale
     (sr_ticket_number, sr_item_sk) = (ss_ticket_number, ss_item_sk).
  3. Recursive closure from the kept store_sales + store_returns rows over the
     TPC-DS FK edges: every referenced row, and every row those reference, is
     copied whole from the full database. The tables reached this way
     (date_dim, time_dim, item, customer, customer_demographics,
     household_demographics, income_band, customer_address, store, promotion,
     reason) hold ONLY referenced rows.
  4. Every other table (catalog/web sales + returns, inventory, call_center,
     catalog_page, ship_mode, warehouse, web_page, web_site): the per-table rule,
     no closure (outside E's join, so it cannot affect the guarantee).

SEEDED and deterministic: in steps 1 and 4 a row is selected by ranking/thresholding
``hash(xor(hash(rowid), mix))`` (DuckDB ``hash``; ``mix`` = 64-bit BLAKE2b of the
table name, the (ratio, min, max) setting and the seed), so
  * the same (full DB, seed, setting) always gives the same sample (for a given
    DuckDB version -- ``hash`` is not guaranteed stable across versions);
  * different tables, and the small vs large setting, draw independently;
  * replicas use different seeds: primary = seed 0, rep<i> = seed i
    (parallel_vms/make_var_samples.py).
Selection per table of n rows (the per-table rule of _sample_db_common):
  n <= min_rows -> all rows; n*ratio < min_rows -> the min_rows lowest hashes;
  n*ratio < max_rows -> rows whose hash < ratio * 2^64 (Bernoulli at ``ratio``);
  else -> the max_rows lowest hashes. ``rowid`` is stable because the cached full
DB is read-only.
"""
from __future__ import annotations

import os
import sys
import hashlib
import time
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # tasks/ on path
import _sample_db_common as common  # noqa: E402

ROOT = "store_sales"
CHILD = "store_returns"
# (child cols) = (parent cols): the 1:1 link from a sale line to its return.
CHILD_LINK = (("sr_ticket_number", "ss_ticket_number"), ("sr_item_sk", "ss_item_sk"))
METHOD = "join_synopsis(store_sales LEFT JOIN store_returns)"


def closure_edges(edges, start=(ROOT, CHILD)):
    """FK edges reachable from ``start`` (transitively) and the tables they reach."""
    reach, used = set(start), []
    while True:
        new = [e for e in edges if e[0] in reach and e not in used]
        if not new:
            return used, reach
        for e in new:
            used.append(e)
            reach.add(e[2])


_HASH_SPACE = 2 ** 64  # DuckDB hash() is a UBIGINT


def seeded_sample(con, table, n, min_rows, max_rows, sample_ratio, seed):
    """Create ``main.<table>`` from ``_dl_orig.main.<table>`` by the per-table rule,
    selecting rows deterministically by ``hash(xor(hash(rowid), mix))``. Returns the mode."""
    # 64-bit mix of (table, setting, seed), XOR-ed into the row's hash and hashed
    # AGAIN: a full re-mix, so different seeds / tables / settings rank rows
    # independently (multi-argument hash(rowid, seed, salt) only flips fixed bits
    # of one row hash, which made e.g. the small and large draws disjoint).
    tag = f"{table}|{float(sample_ratio):.6g}|{int(min_rows)}|{int(max_rows)}|{int(seed)}"
    mix = int.from_bytes(hashlib.blake2b(tag.encode(), digest_size=8).digest(), "big")
    key = f"hash(xor(hash(rowid), {mix}::UBIGINT))"
    src, dst = f'_dl_orig.main."{table}"', f'main."{table}"'
    if n <= min_rows:
        con.execute(f"CREATE TABLE {dst} AS SELECT * FROM {src}")
        return "copy"
    if n * sample_ratio < min_rows:
        con.execute(f"CREATE TABLE {dst} AS SELECT * FROM {src} ORDER BY {key} LIMIT {int(min_rows)}")
        return "min"
    if n * sample_ratio < max_rows:
        thr = min(int(sample_ratio * _HASH_SPACE), _HASH_SPACE - 1)
        con.execute(f"CREATE TABLE {dst} AS SELECT * FROM {src} WHERE {key} < {thr}::UBIGINT")
        return "ratio"
    con.execute(f"CREATE TABLE {dst} AS SELECT * FROM {src} ORDER BY {key} LIMIT {int(max_rows)}")
    return "max"


def build(db_path, *, sample_ratio, min_rows, max_rows, logger=None, seed=0) -> str:
    """Build ``<db_path sibling>.sample`` (see module docstring) and return its path.
    ``sample_ratio`` / ``min_rows`` / ``max_rows`` size the store_sales sample
    (step 1) and every step-4 table; ``seed`` selects the draw (primary 0,
    replicas 1..N)."""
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
        if ROOT not in tables or CHILD not in tables:
            raise ValueError(f"{src} lacks {ROOT} / {CHILD}")
        edges, reached = closure_edges(common._applicable_edges(con, common.TPCDS_FK_EDGES))
        modes = {}
        # 1. uniform sample of the root.
        n = con.execute(f'SELECT count(*) FROM _dl_orig.main."{ROOT}"').fetchone()[0]
        modes[ROOT] = seeded_sample(con, ROOT, n, min_rows, max_rows, sample_ratio, seed)
        # 2. every return of a sampled sale.
        link = " AND ".join(f"r.{c} = s.{p}" for c, p in CHILD_LINK)
        con.execute(f'CREATE TABLE main."{CHILD}" AS SELECT r.* FROM _dl_orig.main."{CHILD}" r '
                    f'WHERE EXISTS (SELECT 1 FROM main."{ROOT}" s WHERE {link})')
        modes[CHILD] = "returns_of_sampled_sales"
        # 3. reached tables start empty; the closure fills exactly the referenced rows.
        for t in tables:
            if t in reached and t not in (ROOT, CHILD):
                con.execute(f'CREATE TABLE main."{t}" AS SELECT * FROM _dl_orig.main."{t}" LIMIT 0')
                modes[t] = "closure"
        added = common._fk_close_conn(con, "_dl_orig", edges)
        ev("fk_close_end", kind="fk_close", n_edges=len(edges), by_table=added)
        # 4. everything else: per-table rule, no closure.
        for t in tables:
            if t not in modes:
                n = con.execute(f'SELECT count(*) FROM _dl_orig.main."{t}"').fetchone()[0]
                modes[t] = seeded_sample(con, t, n, min_rows, max_rows, sample_ratio, seed)
        con.execute("DETACH _dl_orig")
    finally:
        con.close()
    common.write_sizes_sidecar(str(out), str(src), logger=logger)
    ev("materialize_end", kind="sample_db", sample_db=str(out), method=METHOD,
       modes=modes, elapsed_s=round(time.perf_counter() - t0, 6))
    return str(out)
