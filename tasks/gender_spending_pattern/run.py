#!/usr/bin/env python3
"""
run.py  —  gender_spending_pattern task setup

Creates a project folder containing:
    db.duckdb         — synthetic TPC-DS database with 4-attribute XOR gender
                        signal injected into net_paid columns only
    task.md           — task description
    test_synthesis.py — validation script for the synthesized database

When ``--mode duckloop`` is selected, ``runner.run_task`` additionally
assembles a ``duckloop/`` package and ``duckloop_readme.md`` into the
project directory based on the ``--materialize`` / ``--parallel`` /
``--sample`` flags. See ``tasks/runner.py``.

The original base_sf{sf}.duckdb is never modified.

Usage:
    python run.py --mode <vanilla|duckloop> --sf <sf> --model <model> --run_id <id>
                  [--materialize temp_table|perm_table]
                  [--parallel batched] [--sample multi_ratio]
                  [--interactive]
"""

import shutil
import sys
import time
import duckdb
import pandas as pd
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from runner import REPO_ROOT, run_task

TASK_NAME = "gender_spending_pattern"
TASK_DIR  = Path(__file__).parent

# ── Synthesis constants ───────────────────────────────────────────────────────

# Ground-truth GROUP BY attributes injected by the synthesis:
#   d_weekend_bin   : date_dim.d_weekend = 'Y' → 1, else 0
#   dmail_bin       : promotion.p_channel_dmail = 'Y' → 1, else 0
#   item_price_high : i_current_price >= median → 1, else 0
#   channel_online  : catalog_sales / web_sales → 1, store_sales → 0
#
# XOR parity = (d_weekend_bin + dmail_bin + item_price_high + channel_online) % 2
#   Even parity (0) → F→M: F's net_paid × (F_g − T)/F_g,  M's × (M_g + T)/M_g
#   Odd  parity (1) → M→F: M's net_paid × (M_g − T)/M_g,  F's × (F_g + T)/F_g
#
# T = min over all 32 (group × gender) net_paid bucket totals.
# Only net_paid is modified; all other columns are untouched.

CHANNELS = [
    dict(table="store_sales",
         pk=("ss_ticket_number", "ss_item_sk"),
         demo="ss_cdemo_sk",       date="ss_sold_date_sk",
         promo="ss_promo_sk",      item="ss_item_sk",
         paid="ss_net_paid",       online=0),
    dict(table="catalog_sales",
         pk=("cs_order_number", "cs_item_sk"),
         demo="cs_bill_cdemo_sk",  date="cs_sold_date_sk",
         promo="cs_promo_sk",      item="cs_item_sk",
         paid="cs_net_paid",       online=1),
    dict(table="web_sales",
         pk=("ws_order_number", "ws_item_sk"),
         demo="ws_bill_cdemo_sk",  date="ws_sold_date_sk",
         promo="ws_promo_sk",      item="ws_item_sk",
         paid="ws_net_paid",       online=1),
]

ITEM_BINARY_SQL = """
CREATE OR REPLACE TEMP TABLE item_binary AS
SELECT i_item_sk,
       CASE WHEN i_current_price >= (
           SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY i_current_price)
           FROM item WHERE i_current_price IS NOT NULL
       ) THEN 1 ELSE 0 END AS item_price_high
FROM item;
"""


# ── Synthesis helpers ─────────────────────────────────────────────────────────

def _channel_fragment(ch: dict) -> str:
    """SELECT fragment for one sales channel contributing to all_sales."""
    t, (pk0, pk1) = ch["table"], ch["pk"]
    return f"""
        SELECT cd.cd_gender                                       AS gender,
               CASE WHEN dd.d_weekend='Y' THEN 1 ELSE 0 END      AS d_weekend_bin,
               CASE WHEN p.p_channel_dmail='Y' THEN 1 ELSE 0 END AS dmail_bin,
               ib.item_price_high,
               {ch['online']}                                     AS channel_online,
               {t}.{ch['paid']}                                   AS net_paid,
               {t}.{pk0}                                          AS pk0,
               {t}.{pk1}                                          AS pk1
        FROM {t}
        JOIN customer_demographics cd ON {t}.{ch['demo']}  = cd.cd_demo_sk
        JOIN date_dim              dd ON {t}.{ch['date']}  = dd.d_date_sk
        JOIN promotion              p ON {t}.{ch['promo']} = p.p_promo_sk
        JOIN item_binary           ib ON {t}.{ch['item']}  = ib.i_item_sk
        WHERE {t}.{ch['paid']} IS NOT NULL AND cd.cd_gender IN ('F', 'M')"""


def _build_all_sales(con: duckdb.DuckDBPyConnection):
    """Materialise all_sales temp table: one row per transaction with group keys."""
    sql = " UNION ALL ".join(_channel_fragment(ch) for ch in CHANNELS)
    con.execute(f"CREATE OR REPLACE TEMP TABLE all_sales AS {sql}")


def _compute_stats(con: duckdb.DuckDBPyConnection) -> tuple[pd.DataFrame, float]:
    """Return per-group (f_total, m_total) and T = min over all 32 bucket totals."""
    stats = con.execute("""
        SELECT d_weekend_bin, dmail_bin, item_price_high, channel_online,
               (d_weekend_bin + dmail_bin + item_price_high + channel_online) % 2
                   AS xor_parity,
               SUM(CASE WHEN gender='F' THEN net_paid ELSE 0 END) AS f_total,
               SUM(CASE WHEN gender='M' THEN net_paid ELSE 0 END) AS m_total
        FROM all_sales
        GROUP BY d_weekend_bin, dmail_bin, item_price_high, channel_online
        ORDER BY d_weekend_bin, dmail_bin, item_price_high, channel_online
    """).fetchdf()
    T = float(min(stats["f_total"].min(), stats["m_total"].min()))
    return stats, T


def _apply_synthesis(con: duckdb.DuckDBPyConnection, stats: pd.DataFrame, T: float):
    """
    For each channel table, compute per-transaction proportional scaling factors
    and UPDATE net_paid in-place.

    Even-parity group (F→M): F scaled by (F_g - T)/F_g, M by (M_g + T)/M_g
    Odd-parity  group (M→F): M scaled by (M_g - T)/M_g, F by (F_g + T)/F_g
    """
    con.register("_stats_df", stats)
    con.execute("CREATE OR REPLACE TEMP TABLE group_stats AS SELECT * FROM _stats_df")
    con.unregister("_stats_df")

    for ch in CHANNELS:
        t, (pk0, pk1) = ch["table"], ch["pk"]
        t0 = time.time()

        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE _sf AS
            SELECT {t}.{pk0} AS pk0,
                   {t}.{pk1} AS pk1,
                   CASE
                     WHEN cd.cd_gender='F' AND gs.xor_parity=0
                         THEN (gs.f_total - {T}) / gs.f_total
                     WHEN cd.cd_gender='M' AND gs.xor_parity=0
                         THEN (gs.m_total + {T}) / gs.m_total
                     WHEN cd.cd_gender='F' AND gs.xor_parity=1
                         THEN (gs.f_total + {T}) / gs.f_total
                     WHEN cd.cd_gender='M' AND gs.xor_parity=1
                         THEN (gs.m_total - {T}) / gs.m_total
                   END AS sf
            FROM {t}
            JOIN customer_demographics cd ON {t}.{ch['demo']}  = cd.cd_demo_sk
            JOIN date_dim              dd ON {t}.{ch['date']}  = dd.d_date_sk
            JOIN promotion              p ON {t}.{ch['promo']} = p.p_promo_sk
            JOIN item_binary           ib ON {t}.{ch['item']}  = ib.i_item_sk
            JOIN group_stats gs
              ON  gs.d_weekend_bin   = CASE WHEN dd.d_weekend='Y' THEN 1 ELSE 0 END
             AND  gs.dmail_bin       = CASE WHEN p.p_channel_dmail='Y' THEN 1 ELSE 0 END
             AND  gs.item_price_high = ib.item_price_high
             AND  gs.channel_online  = {ch['online']}
            WHERE {t}.{ch['paid']} IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        """)
        con.execute(f"""
            UPDATE {t}
            SET    {ch['paid']} = {ch['paid']} * _sf.sf
            FROM   _sf
            WHERE  {t}.{pk0} = _sf.pk0
              AND  {t}.{pk1} = _sf.pk1
        """)
        n = con.execute("SELECT COUNT(*) FROM _sf").fetchone()[0]
        print(f"[setup]   {t}: {n:,} rows scaled ({time.time() - t0:.1f}s)")


# ── Task setup ────────────────────────────────────────────────────────────────

def setup(project_dir: Path, mode: str, sf: str) -> None:
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not db_src.exists():
        raise FileNotFoundError(f"Database not found: {db_src}")

    # Copy clean database into project directory
    db_dst = project_dir / "db.duckdb"
    print(f"[setup] Copying {db_src.name} → db.duckdb ...")
    shutil.copy2(db_src, db_dst)

    # Inject XOR-parity gender signal into net_paid
    print("[setup] Applying gender-spending synthesis ...")
    con = duckdb.connect(str(db_dst))
    con.execute(ITEM_BINARY_SQL)
    _build_all_sales(con)
    stats, T = _compute_stats(con)
    _apply_synthesis(con, stats, T)
    con.close()
    print(f"[setup] Synthesis complete  (T = {T:,.0f})")

    # Copy task description into project directory
    if mode == "vanilla":
        task_src = TASK_DIR / "task_vanilla.md"
    else:
        task_src = TASK_DIR / "task.md"   # duckloop version (to be added later)

    if not task_src.exists():
        raise FileNotFoundError(f"Task file not found: {task_src}")
    shutil.copy2(task_src, project_dir / "task.md")


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    run_task(
        task_name    = TASK_NAME,
        setup_fn     = setup,
        valid_modes  = ["vanilla", "duckloop"],
        result_files = ["distribution_diff_discovery.py", "shopping_attributes.sql"],
        description  = __doc__,
    )
