"""Per-task up-front sample database for ``habitual_returner_discovery``.

HARNESS-ONLY (lives under ``tasks/``, never shipped into the agent-readable
``duckloop/`` package). ``runner.setup_duckloop_variant`` dispatches here by
task name to build ``db.sample.duckdb`` before the agent runs.

Sampling method — CUSTOMER-LEVEL (not row-level).
------------------------------------------------
The task is customer-centric: a customer is a positive iff a strict-time 4-hop
cross-channel chain
    store_returns -> catalog_sales -> catalog_returns -> web_sales
exists for them on the full data (see habitual_returner_label.sql), and the
metric (coverage / purity) is computed per-customer against the label table.

Independent per-*row* sampling is wrong for this task: because each customer has
many transactions, keeping ~10% of rows keeps ~30% of customers, so the sample
neither shrinks the distinct-customer count to the ratio nor preserves per-
customer coverage/purity. Instead we sample by CUSTOMER:

  1. Pick a target NUMBER of customers ``S`` — ``round(sample_ratio * total)``
     clamped to ``[min_rows, max_rows]`` (a bounded, ~constant customer count
     across scale factors, not a fraction that explodes/collapses; set
     ``min_rows == max_rows`` or ``target_customers`` to pin an exact count).
     Selected deterministically per label class (hash-ordered) to keep the
     positive/negative balance.
  2. Keep every fact row OWNED by a customer in ``S`` (its bill/refunded/main
     customer column) -> each selected customer's full history is present.
  3. Chain closure: the ground-truth chain HOPS customers (its last hop links
     ``cr_returning_customer_sk`` -> ``ws_bill_customer_sk``, a possibly-different
     customer), so owner-filtering alone would drop the tail of a selected
     positive's chain. Add back one full chain per selected positive (rows keyed
     by source ``rowid``, folded into the owner filter with ``OR`` so no
     duplicates) so every selected positive stays recoverable.
  4. Restrict ``habitual_returner_labels`` to ``S`` and FK-close so the kept fact
     rows' dimensions exist.

Result: distinct (labelled) customers == ``sample_ratio`` x total, and
coverage/purity on the sample match the full data (a selected positive keeps an
intact chain; a selected negative keeps its full history yet still has no chain).

The ground-truth chain must stay here (harness-only) — encoding it in a bundled
duckloop file would leak the answer to the agent.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # tasks/ on path
import _sample_db_common as common  # noqa: E402


# Each fact table's "owner" customer column — a customer's own activity.
_OWNER = {
    "store_sales": "ss_customer_sk",
    "store_returns": "sr_customer_sk",
    "catalog_sales": "cs_bill_customer_sk",
    "catalog_returns": "cr_refunded_customer_sk",
    "web_sales": "ws_bill_customer_sk",
    "web_returns": "wr_refunded_customer_sk",
}
# Ground-truth chain tables -> the column in _hab_chosen holding their source rowid.
_CHAIN_ROWID_COL = {
    "store_returns": "r1id", "catalog_sales": "s2id",
    "catalog_returns": "r2id", "web_sales": "s3id",
}
# One full ground-truth chain per SELECTED positive (labels already restricted to S).
_CHOSEN_SQL = """
    CREATE TEMP TABLE _hab_chosen AS
    WITH ch AS (
        SELECT r1.rowid AS r1id, s2.rowid AS s2id, r2.rowid AS r2id, s3.rowid AS s3id,
               row_number() OVER (PARTITION BY r1.sr_customer_sk
                                  ORDER BY r1.rowid, s2.rowid) AS rn
        FROM src.main.store_returns   r1
        JOIN src.main.catalog_sales   s2 ON r1.sr_customer_sk          = s2.cs_bill_customer_sk
                                        AND r1.sr_returned_date_sk      < s2.cs_sold_date_sk
        JOIN src.main.catalog_returns r2 ON s2.cs_order_number          = r2.cr_order_number
                                        AND s2.cs_sold_date_sk           < r2.cr_returned_date_sk
        JOIN src.main.web_sales       s3 ON r2.cr_returning_customer_sk = s3.ws_bill_customer_sk
                                        AND r2.cr_returned_date_sk       < s3.ws_sold_date_sk
        WHERE r1.sr_customer_sk IN (
            SELECT customer_sk FROM main.habitual_returner_labels WHERE habitual_returner = 1)
    )
    SELECT * FROM ch WHERE rn = 1
"""

def build(db_path, *, sample_ratio, min_rows, max_rows, logger=None, seed=0,
          target_customers=None) -> str:
    """Build ``<db_path sibling>.sample`` by CUSTOMER-level sampling (see module
    docstring). The number of customers kept ``T`` is ``target_customers`` if
    given, else ``round(sample_ratio * total_customers)`` clamped to
    ``[min_rows, max_rows]`` — so ``min_rows`` / ``max_rows`` act as a floor / cap
    on the CUSTOMER COUNT (not a row count). Pass ``min_rows == max_rows`` (or an
    explicit ``target_customers``) to pin an exact customer count at every scale
    factor, keeping the sample a bounded, ~constant size. Returns the sample path.

    Falls back to the generic stratified builder if the label table is absent."""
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
        con.execute(f"ATTACH '{src}' AS src (READ_ONLY)")
        tables = [r[0] for r in con.execute(
            "SELECT table_name FROM duckdb_tables() "
            "WHERE database_name='src' AND schema_name='main' ORDER BY table_name").fetchall()]

        if "habitual_returner_labels" not in tables:
            con.execute("DETACH src")
            con.close()
            return common.build_sample_db(
                db_path, min_rows=min_rows, max_rows=max_rows,
                sample_ratio=sample_ratio, logger=logger)

        # 1. target customer COUNT, split per label class (stratified -> keep balance).
        n_pos, n_neg = con.execute(
            "SELECT count(*) FILTER (WHERE habitual_returner = 1), "
            "       count(*) FILTER (WHERE habitual_returner = 0) "
            "FROM src.main.habitual_returner_labels").fetchone()
        total = n_pos + n_neg
        if target_customers is not None:
            target = int(target_customers)
        else:
            target = int(round(sample_ratio * total))
            target = max(int(min_rows), min(target, int(max_rows)))  # clamp to [min,max]
        target = max(0, min(target, total))
        keep_pos = min(n_pos, int(round(target * n_pos / total))) if total else 0
        keep_neg = min(n_neg, target - keep_pos)

        # 2. deterministic per-class selection (hash-ordered top-N), labels -> S.
        pick = (
            "(SELECT customer_sk FROM src.main.habitual_returner_labels WHERE habitual_returner=1 "
            f"ORDER BY hash(customer_sk * 2654435761 + {int(seed)}) LIMIT {keep_pos}) "
            "UNION ALL "
            "(SELECT customer_sk FROM src.main.habitual_returner_labels WHERE habitual_returner=0 "
            f"ORDER BY hash(customer_sk * 2654435761 + {int(seed) + 1}) LIMIT {keep_neg})")
        con.execute(
            "CREATE TABLE main.habitual_returner_labels AS "
            "SELECT * FROM src.main.habitual_returner_labels "
            f"WHERE customer_sk IN ({pick})")
        con.execute("CREATE TEMP TABLE _keep_cust AS "
                    "SELECT customer_sk FROM main.habitual_returner_labels")
        if logger is not None:
            logger.event("materialize_start", kind="customer_sample",
                         total_customers=total, target=target,
                         kept_pos=keep_pos, kept_neg=keep_neg)

        # 3. one full ground-truth chain per selected positive (rowids in source).
        chain_ok = set(_CHAIN_ROWID_COL) <= set(tables)
        if chain_ok:
            con.execute(_CHOSEN_SQL)

        # 4. build each table: fact = owned-by-S (OR a chain row); else empty.
        for t in tables:
            if t == "habitual_returner_labels":
                continue
            owner = _OWNER.get(t)
            if owner is not None:
                cond = f'"{owner}" IN (SELECT customer_sk FROM _keep_cust)'
                if chain_ok and t in _CHAIN_ROWID_COL:
                    cond += f' OR rowid IN (SELECT {_CHAIN_ROWID_COL[t]} FROM _hab_chosen)'
                con.execute(f'CREATE TABLE main."{t}" AS SELECT * FROM src.main."{t}" WHERE {cond}')
            else:
                # dimension / non-customer table: start empty; FK closure fills
                # in exactly the parent rows the kept facts reference.
                con.execute(f'CREATE TABLE main."{t}" AS SELECT * FROM src.main."{t}" LIMIT 0')

        if chain_ok:
            con.execute("DROP TABLE _hab_chosen")
        con.execute("DROP TABLE _keep_cust")
        con.execute("DETACH src")
    finally:
        con.close()

    # 5. FK closure: pull back the dimension rows the kept fact rows reference.
    common.fk_close(str(out), str(src))
    # 6. Sizes sidecar (exact counts + per-column NDV/width) so the wrap variant's
    #    plan-cost estimator works — the custom path above never touches
    #    build_sample_db, which is where the generic builder writes it.
    common.write_sizes_sidecar(str(out), str(src), logger=logger)
    return str(out)
