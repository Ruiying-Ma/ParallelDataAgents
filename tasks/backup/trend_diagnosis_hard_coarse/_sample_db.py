"""Per-task up-front sample database for ``trend_diagnosis``.

HARNESS-ONLY (lives under ``tasks/``, never shipped into the agent-readable
``duckloop/`` package). ``runner.setup_duckloop_variant`` dispatches here by
task name to build ``db.sample.duckdb`` before the agent runs.

Sampling method — (item, store) ENTITY level (not row-level).
------------------------------------------------------------
The trend (``trend.sql`` = TPC-DS Q64) ends in a SELF-JOIN of ``cross_sales``
with itself on ``(item_sk, store_name, store_zip)`` across consecutive years
(``cs2.syear = cs1.syear + 1``). A row survives only if it finds a partner with
the same ``(item, store)`` in the adjacent year, so the spike lives in *matched
year-pairs*, not in raw rows.

Independent per-ROW sampling is therefore wrong: both partners of a match
survive only with probability ~p*p, so matched support (and the spike) collapse
quadratically — a uniform 10% row-sample of sf10 keeps ~1% of matches and the
spike vanishes. Instead we sample the ENTITY the self-join is built on — the
``(item_sk, store_name, store_zip)`` pair — and keep every row of a kept entity
(all years, all customers/addresses). Then matched support scales ~p (linearly)
and ``cross_sales(sample) = full cross_sales ∩ kept entities`` — the ideal
uniform sample of cross_sales, reproducible on the base tables.

  1. Pick a target NUMBER of (item, store) entities ``T`` —
     ``round(sample_ratio * total_pairs)``. Size is driven PURELY by the ratio;
     the generic ``min_rows`` / ``max_rows`` are ignored (they arrive row-scaled
     from the worker and don't map to the entity unit). Selected deterministically
     (hash-ordered) so the build is reproducible / cache-stable — NOT DuckDB's
     random ``USING SAMPLE``.
  2. ``store_sales`` — keep every row of a kept ``(item, store)`` entity.
  3. ``store_returns`` and ``catalog_sales`` / ``catalog_returns`` — keep by kept
     ITEM, NOT by the pair. Their joins are store-INDEPENDENT: ``ss<->sr`` joins
     on ``(item, ticket_number)`` (only ~1.8% of returns share the sale's store,
     so pair-filtering drops ~98% of the returns a kept sale needs and collapses
     cross_sales), and the ``cs_ui`` HAVING filter is per-item (no store). Keeping
     these by item makes both joins resolve exactly for kept items.
  4. Every other table starts empty; FK closure pulls back exactly the dimension
     rows the kept facts reference (customer + its ``c_current_*`` snapshots,
     the two demographics / income_band / address snapshots, date, store,
     promotion, item) — which is also what makes the income-band/dependents
     ground-truth predicate resolve. web_* / inventory stay empty (unused by the
     trend).

The entity key is ``(item, s_store_name, s_zip)`` (resolved via the ``store``
dimension), not ``(item, ss_store_sk)`` — the self-join matches on name+zip, so
if a store's SCD history gives several ``s_store_sk`` with the same name+zip they
are one entity and must be kept together.

Sizing note: the binding statistical floor is the ground-truth SUBGROUP's support
(~21.5% of the sample), not the full trend's, so target the subgroup — see the
per-scale ``sample_ratio`` calibrated in the worker configs. Falls back to the
generic stratified builder if ``store_sales`` is absent.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # tasks/ on path
import _sample_db_common as common  # noqa: E402


# catalog_returns is kept whole per item (small; cs_ui's cs<->cr join needs it).
# store_returns and catalog_sales are trimmed to only the rows their semi-joins
# actually consume (see below), and store_sales is the pair-sampled driver.
_ITEM_FACT = {
    "catalog_returns": "cr_item_sk",
}
# Two big fact tables are pure SEMI-JOIN filters in the trend and can be trimmed
# to just the rows their joins consume, losing NOTHING:
#
#   catalog_sales — consumed only by the cs_ui CTE, which INNER-joins
#     catalog_sales <-> catalog_returns on (item, order_number). Only rows with a
#     matching return ever affect cs_ui (~10% of the table); keep just those (for
#     kept items). Preserves cs_ui membership EXACTLY, ~10x smaller.
#
#   store_returns — cross_sales INNER-joins store_sales <-> store_returns on
#     (item, ticket_number) and no sr column reaches the output. So a return only
#     matters if it matches a KEPT store_sales row. Since store_sales is sampled
#     to ~1%, keeping returns "by item" retains ~36x dead weight; keep only returns
#     that match a kept sale on (item, ticket). Preserves ss<->sr EXACTLY, ~37x
#     smaller. (Built AFTER store_sales, since it references the kept sales.)


def build(db_path, *, sample_ratio, min_rows, max_rows, logger=None, seed=0,
          target_pairs=None) -> str:
    """Build ``<db_path sibling>.sample`` by (item, store)-entity sampling (see
    module docstring). The number of entities kept ``T`` is ``target_pairs`` if
    given, else ``round(sample_ratio * total_pairs)``. Sizing is driven purely by
    ``sample_ratio``; ``min_rows`` / ``max_rows`` are accepted for signature
    compatibility with the generic builder but IGNORED (they arrive row-scaled and
    don't map to the entity unit). Returns the sample path.

    Falls back to the generic stratified builder if ``store_sales`` is absent."""
    if not (0 < sample_ratio <= 1):
        raise ValueError(f"sample_ratio must be in (0, 1], got {sample_ratio!r}.")
    src = Path(db_path)
    if not src.exists():
        raise FileNotFoundError(f"original database not found: {src}")
    out = common.sample_db_path(src)
    if out.resolve() == src.resolve():
        raise ValueError(f"refusing to sample {src} onto itself.")
    if out.exists():
        os.remove(out)

    con = duckdb.connect(str(out))
    try:
        # sf100 builds are memory-heavy (DISTINCT over ~288M store_sales rows ->
        # ~50M (item,store) pairs, plus the hash-ordered LIMIT sort). Workers are
        # ~31 GB RAM with NO swap, so without spilling DuckDB would OOM-kill the
        # build. Give it a temp dir on the (roomy) sample-side filesystem and drop
        # insertion-order preservation so large CREATE TABLE AS SELECTs stream
        # instead of buffering. Best-effort: ignore if a PRAGMA is unsupported.
        for _pragma in (
            f"SET temp_directory='{out.parent / (out.name + '.tmp')}'",
            "SET preserve_insertion_order=false",
        ):
            try:
                con.execute(_pragma)
            except Exception:
                pass
        con.execute(f"ATTACH '{src}' AS src (READ_ONLY)")
        tables = [r[0] for r in con.execute(
            "SELECT table_name FROM duckdb_tables() "
            "WHERE database_name='src' AND schema_name='main' ORDER BY table_name").fetchall()]

        if "store_sales" not in tables or "store" not in tables:
            con.execute("DETACH src")
            con.close()
            return common.build_sample_db(
                db_path, min_rows=min_rows, max_rows=max_rows,
                sample_ratio=sample_ratio, logger=logger)

        # 1. the entity universe = distinct (item, store_name, store_zip), and a
        #    deterministic target-count subset (hash-ordered top-N).
        con.execute("""CREATE TEMP TABLE _pairs AS
            SELECT DISTINCT ss.ss_item_sk AS item_sk,
                            s.s_store_name AS sname, s.s_zip AS szip
            FROM src.main.store_sales ss
            JOIN src.main.store s ON ss.ss_store_sk = s.s_store_sk""")
        n_pairs = con.execute("SELECT count(*) FROM _pairs").fetchone()[0]
        # Size purely by ratio over the (item,store) entities. ``min_rows`` /
        # ``max_rows`` are accepted for signature compatibility with the generic
        # builder but IGNORED here: they arrive row-scaled from the worker and do
        # not map to the entity unit, so applying them would distort the ratio.
        if target_pairs is not None:
            target = int(target_pairs)
        else:
            target = int(round(sample_ratio * n_pairs))
        target = max(1, min(target, n_pairs))

        con.execute(f"""CREATE TEMP TABLE _keep_pairs AS
            SELECT item_sk, sname, szip FROM _pairs
            ORDER BY hash(CAST(item_sk AS VARCHAR)||'|'||coalesce(sname,'')||'|'
                          ||coalesce(szip,'')||'|'||CAST({int(seed)} AS VARCHAR))
            LIMIT {target}""")
        con.execute("CREATE TEMP TABLE _keep_items AS SELECT DISTINCT item_sk FROM _keep_pairs")
        if logger is not None:
            logger.event("materialize_start", kind="pair_sample",
                         total_pairs=n_pairs, target_pairs=target)

        # 2-4. build each table. store_sales FIRST (whole rows of a kept
        # (item, store_name, store_zip) entity) — store_returns is filtered
        # against it below, so it must exist first.
        con.execute("""CREATE TABLE main.store_sales AS
            SELECT ss.* FROM src.main.store_sales ss
            JOIN src.main.store s ON ss.ss_store_sk = s.s_store_sk
            JOIN _keep_pairs k
              ON ss.ss_item_sk = k.item_sk
             AND s.s_store_name IS NOT DISTINCT FROM k.sname
             AND s.s_zip        IS NOT DISTINCT FROM k.szip""")
        for t in tables:
            if t == "store_sales":
                continue  # already built above
            elif t == "store_returns":
                # Only returns matching a KEPT sale on (item, ticket) are consumed
                # by cross_sales' ss<->sr join; the rest are dead weight. Exact.
                con.execute("""CREATE TABLE main.store_returns AS
                    SELECT sr.* FROM src.main.store_returns sr
                    WHERE EXISTS (SELECT 1 FROM main.store_sales ss
                                  WHERE ss.ss_item_sk = sr.sr_item_sk
                                    AND ss.ss_ticket_number = sr.sr_ticket_number)""")
            elif t == "catalog_sales":
                # Only rows with a matching return (kept item) affect cs_ui; keep
                # just those (~10% of catalog_sales) — cs_ui membership is exact.
                con.execute("""CREATE TABLE main.catalog_sales AS
                    SELECT cs.* FROM src.main.catalog_sales cs
                    JOIN _keep_items k ON cs.cs_item_sk = k.item_sk
                    WHERE EXISTS (SELECT 1 FROM src.main.catalog_returns cr
                                  WHERE cr.cr_item_sk = cs.cs_item_sk
                                    AND cr.cr_order_number = cs.cs_order_number)""")
            elif t in _ITEM_FACT:
                ic = _ITEM_FACT[t]
                con.execute(f'CREATE TABLE main."{t}" AS SELECT f.* FROM src.main."{t}" f '
                            f'JOIN _keep_items k ON f."{ic}" = k.item_sk')
            else:
                # dimension / unused fact: start empty; FK closure fills dims.
                con.execute(f'CREATE TABLE main."{t}" AS SELECT * FROM src.main."{t}" LIMIT 0')

        con.execute("DROP TABLE _keep_pairs")
        con.execute("DROP TABLE _keep_items")
        con.execute("DROP TABLE _pairs")
        con.execute("DETACH src")
    finally:
        con.close()

    # 5. FK closure: pull back the dimension rows the kept facts reference.
    common.fk_close(str(out), str(src))
    # 6. sizes sidecar (this custom path bypasses build_sample_db, which is where
    #    the generic builder writes it) so the wrap plan-cost estimator works.
    common.write_sizes_sidecar(str(out), str(src), logger=logger)
    return str(out)
