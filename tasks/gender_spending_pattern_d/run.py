#!/usr/bin/env python3
"""
run.py  —  gender_spending_pattern task setup

Four-attribute variant of the gender_spending_pattern family (gender_spending_pattern_b
plus one): the injected gender signal is a 4-attribute XOR (hidden in every
lower-order marginal), each attribute a numeric column cut at its median:
item price x customer purchase estimate x household income x household vehicles.

Creates a project folder containing:
    db.duckdb            — synthetic TPC-DS database with the gender signal
                           injected into net_paid columns only
    task.md              — task description
    metrics_template.sql — SQL template (avg_diff) referenced by task.md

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

TASK_NAME = "gender_spending_pattern_d"
TASK_DIR  = Path(__file__).parent

# ── Synthesis constants ───────────────────────────────────────────────────────

# Ground-truth GROUP BY attributes injected by the synthesis (4 attributes,
# each a numeric column cut at its median, NULL → 0):
#   item_price_high : item.i_current_price >= median over items (NULL price → 0)
#   purchase_high   : customer_demographics.cd_purchase_estimate >= median
#   income_high     : income_band.ib_lower_bound of the sale's household >= median
#                     over households (NULL / no household → 0)
#   vehicles_high   : household_demographics.hd_vehicle_count >= median over
#                     households (1.5, i.e. >= 2; no household → 0)
#
# XOR parity = (sum of the attributes) % 2
#   Even parity (0) → F→M: F's net_paid × (F_g − T)/F_g,  M's × (M_g + T)/M_g
#   Odd  parity (1) → M→F: M's net_paid × (M_g − T)/M_g,  F's × (F_g + T)/F_g
#
# T = min over all 32 (group × gender) net_paid bucket totals.
# Only net_paid is modified; all other columns are untouched.

# (attribute name, SQL expression over the lookup aliases below)
GT_ATTRS = [
    ("item_price_high", "ib.item_price_high"),
    ("purchase_high",   "cd.purchase_high"),
    ("income_high",     "COALESCE(nb.income_high, 0)"),
    ("vehicles_high",   "COALESCE(nb.vehicles_high, 0)"),
]

CHANNELS = [
    dict(table="store_sales",
         pk=("ss_ticket_number", "ss_item_sk"),
         demo="ss_cdemo_sk",       hdemo="ss_hdemo_sk",
         item="ss_item_sk",
         paid="ss_net_paid"),
    dict(table="catalog_sales",
         pk=("cs_order_number", "cs_item_sk"),
         demo="cs_bill_cdemo_sk",  hdemo="cs_bill_hdemo_sk",
         item="cs_item_sk",
         paid="cs_net_paid"),
    dict(table="web_sales",
         pk=("ws_order_number", "ws_item_sk"),
         demo="ws_bill_cdemo_sk",  hdemo="ws_bill_hdemo_sk",
         item="ws_item_sk",
         paid="ws_net_paid"),
]

_MEDIAN = "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY {c}) FROM {t} WHERE {c} IS NOT NULL"

# Named ITEM_BINARY_SQL for build_full_cache.transform; builds the per-table
# lookups (item / customer_demographics / household_demographics) of 0/1 flags.
ITEM_BINARY_SQL = f"""
CREATE OR REPLACE TEMP TABLE item_binary AS
SELECT i_item_sk,
       CASE WHEN i_current_price >= ({_MEDIAN.format(c="i_current_price", t="item")})
            THEN 1 ELSE 0 END AS item_price_high,
       CASE WHEN i_wholesale_cost >= ({_MEDIAN.format(c="i_wholesale_cost", t="item")})
            THEN 1 ELSE 0 END AS wholesale_high
FROM item;
CREATE OR REPLACE TEMP TABLE demo_binary AS
SELECT cd_demo_sk, cd_gender,
       CASE WHEN cd_purchase_estimate >= ({_MEDIAN.format(c="cd_purchase_estimate", t="customer_demographics")})
            THEN 1 ELSE 0 END AS purchase_high
FROM customer_demographics;
CREATE OR REPLACE TEMP TABLE income_binary AS
SELECT hd.hd_demo_sk,
       CASE WHEN ib.ib_lower_bound >= (
           SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ib2.ib_lower_bound)
           FROM household_demographics hd2
           JOIN income_band ib2 ON hd2.hd_income_band_sk = ib2.ib_income_band_sk
       ) THEN 1 ELSE 0 END AS income_high,
       CASE WHEN hd.hd_vehicle_count >= ({_MEDIAN.format(c="hd_vehicle_count", t="household_demographics")})
            THEN 1 ELSE 0 END AS vehicles_high
FROM household_demographics hd
LEFT JOIN income_band ib ON hd.hd_income_band_sk = ib.ib_income_band_sk;
"""


# ── Synthesis helpers ─────────────────────────────────────────────────────────

_NAMES = [n for n, _ in GT_ATTRS]
_PARITY = "(" + " + ".join(_NAMES) + ") % 2"


def _joins(ch: dict) -> str:
    """FROM/JOIN/WHERE shared by all_sales and the per-table scaling factors."""
    t = ch["table"]
    return f"""
        FROM {t}
        JOIN demo_binary           cd ON {t}.{ch['demo']}  = cd.cd_demo_sk
        JOIN item_binary           ib ON {t}.{ch['item']}  = ib.i_item_sk
        LEFT JOIN income_binary    nb ON {t}.{ch['hdemo']} = nb.hd_demo_sk
        WHERE {t}.{ch['paid']} IS NOT NULL AND cd.cd_gender IN ('F', 'M')"""


def _channel_fragment(ch: dict) -> str:
    """SELECT fragment for one sales channel contributing to all_sales."""
    t, (pk0, pk1) = ch["table"], ch["pk"]
    attrs = ",\n".join(f"               {expr} AS {name}" for name, expr in GT_ATTRS)
    return f"""
        SELECT cd.cd_gender AS gender,
{attrs},
               {t}.{ch['paid']} AS net_paid,
               {t}.{pk0} AS pk0,
               {t}.{pk1} AS pk1
        {_joins(ch)}"""


def _build_all_sales(con: duckdb.DuckDBPyConnection):
    """Materialise all_sales temp table: one row per transaction with group keys."""
    sql = " UNION ALL ".join(_channel_fragment(ch) for ch in CHANNELS)
    con.execute(f"CREATE OR REPLACE TEMP TABLE all_sales AS {sql}")


def _compute_stats(con: duckdb.DuckDBPyConnection) -> tuple[pd.DataFrame, float]:
    """Return per-group (f_total, m_total) and T = min over all bucket totals."""
    keys = ", ".join(_NAMES)
    stats = con.execute(f"""
        SELECT {keys}, {_PARITY} AS xor_parity,
               SUM(CASE WHEN gender='F' THEN net_paid ELSE 0 END) AS f_total,
               SUM(CASE WHEN gender='M' THEN net_paid ELSE 0 END) AS m_total
        FROM all_sales
        GROUP BY {keys}
        ORDER BY {keys}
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
    on = "\n             AND ".join(f"gs.{name} = {expr}" for name, expr in GT_ATTRS)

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
            {_joins(ch).replace("WHERE", f"JOIN group_stats gs ON {on}\n        WHERE")}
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

# duckloop task prompts, keyed by the (materialize, parallel, sample, trim) axis
# selection. Only the combination wired below has a calibrated prompt; any other
# combination is unsupported until its task_duckloop_*.md is written.
_DUCKLOOP_PROMPTS = {
    ("perm_table", "batched", None, "topk"): "task_duckloop_mat_perm_para_topk.md",
}


def _resolve_duckloop_prompt(duckloop_cfg: dict | None) -> str:
    """Pick the duckloop task.md from the chosen axes; raise if unsupported."""
    cfg = duckloop_cfg or {}
    key = (cfg.get("materialize"), cfg.get("parallel"), cfg.get("sample"), cfg.get("trim"))
    md = _DUCKLOOP_PROMPTS.get(key)
    if md is None:
        supported = ", ".join(str(k) for k in _DUCKLOOP_PROMPTS)
        raise ValueError(
            f"duckloop prompt unsupported for (materialize, parallel, sample, trim)={key}. "
            f"Supported: {supported}. Add a task_duckloop_*.md and register it in _DUCKLOOP_PROMPTS."
        )
    return md


def setup(project_dir: Path, mode: str, sf: str, vanilla_prompt: str,
          time_limit: str | None = None, duckloop_cfg: dict | None = None) -> None:
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not db_src.exists():
        raise FileNotFoundError(f"Database not found: {db_src}")

    # Copy clean database into project directory
    db_dst = project_dir / "db.duckdb"
    # Reuse a cached full DB (base + deterministic XOR synthesis) if one exists
    # for this (task, sf) — skips the copy + synthesis. Falls back to building it
    # (and populating the cache) if anything is missing/unavailable.
    _reused = False
    try:
        import sys as _sys
        _sys.path.insert(0, str(REPO_ROOT / "tasks"))
        import _db_cache
        # The wrap variants run as --mode vanilla but open db.duckdb READ-ONLY
        # (the agent works off the sample), so they hardlink the read-only cache
        # instantly. Only PLAIN vanilla opens db.duckdb read-WRITE and needs a
        # real writable copy.
        _is_wrap = bool(duckloop_cfg and duckloop_cfg.get("variant"))
        _reused = _db_cache.place_full_db(TASK_NAME, sf, db_dst,
                                          writable=(mode == "vanilla" and not _is_wrap))
        if _reused:
            print(f"[setup] reused cached full db.duckdb "
                  f"({_db_cache.full_db_path(TASK_NAME, sf)})")
    except Exception as _e:
        print(f"[setup] full-DB cache unavailable ({_e}); building fresh")
        _reused = False
    if not _reused:
        print(f"[setup] Copying {db_src.name} → db.duckdb ...")
        shutil.copy2(db_src, db_dst)
        # Inject XOR-parity gender signal into net_paid
        print("[setup] Applying gender-spending synthesis (4-attribute XOR, median cuts) ...")
        con = duckdb.connect(str(db_dst))
        con.execute(ITEM_BINARY_SQL)
        _build_all_sales(con)
        stats, T = _compute_stats(con)
        _apply_synthesis(con, stats, T)
        con.close()
        print(f"[setup] Synthesis complete  (T = {T:,.0f})")
        try:
            import _db_cache  # already on path if the import above worked
            _db_cache.save_full_db(TASK_NAME, sf, db_dst)
            print("[setup] cached full db.duckdb for future reuse")
        except Exception as _e:
            print(f"[setup] could not cache full db.duckdb ({_e})")

    # Copy task description into project directory
    if mode == "vanilla":
        task_src = TASK_DIR / f"task_vanilla_{vanilla_prompt}.md"
    else:
        # duckloop: the prompt is chosen by the materialize / parallel / sample
        # / trim axes; only mat_perm + para + topk is supported today.
        task_src = TASK_DIR / _resolve_duckloop_prompt(duckloop_cfg)

    if not task_src.exists():
        raise FileNotFoundError(f"Task file not found: {task_src}")
    text = task_src.read_text()
    # cmpr_budg ships a hard wall-clock budget: fill the {{time_limit}}
    # placeholder with the value resolved by runner from (task, sf, agent).
    if vanilla_prompt == "cmpr_budg":
        if not time_limit:
            raise ValueError("cmpr_budg requires a time_limit to fill in {{time_limit}}")
        text = text.replace("{{time_limit}}", time_limit)
    (project_dir / "task.md").write_text(text)

    # Copy the metrics SQL template (referenced by task.md as the objective).
    template_src = TASK_DIR / "metrics_template.sql"
    if not template_src.exists():
        raise FileNotFoundError(f"Metrics template not found: {template_src}")
    shutil.copy2(template_src, project_dir / "metrics_template.sql")


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    run_task(
        task_name    = TASK_NAME,
        setup_fn     = setup,
        valid_modes  = ["vanilla", "duckloop"],
        result_files = ["distribution_diff_discovery.py", "shopping_attributes.sql"],
        description  = __doc__,
    )
