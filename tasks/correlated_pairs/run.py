#!/usr/bin/env python3
"""
Project setup for correlated_pairs (correlated column-pair discovery).

Creates a project folder containing:
    db.duckdb        — copy of tpcds/databases/base_sf{sf}.duckdb with all
                       *derived* money columns DROPPED, so the remaining
                       numeric columns are "primitive" measures only
                       (per-unit prices, quantities, counts, raw amounts).
                       This removes TPC-DS's built-in arithmetic-identity
                       shortcuts, leaving the planted cross-table correlation
                       (injected separately) as the intended answer.
    task.md          — task description (vanilla or duckloop variant)

The point of the column drop is correlation-task hygiene: every column whose
name encodes a derivation (ext_*, net_*, *_inc_*) is an exact function (or a
tax-rate multiple) of a primitive we keep, so it only ever reintroduces a
trivially-detectable correlation. We strip those by rule BEFORE any synthesis,
so the only strong correlations left in the base are the few non-named
arithmetic families (tax/refund splits) that the per-entity audit handles, and
— once injected — the planted signal we control.

The original base_sf{sf}.duckdb is never modified (we mutate the copy).

Usage:
    python run.py --mode <vanilla|duckloop> --sf <sf> --model <model> --run_id <id>
                  [--vanilla-prompt cmpr|cmpr_eff|cmpr_budg]
                  [--materialize temp_table|perm_table]
                  [--parallel batched]
                  [--sample multi_ratio|tunable_ratio|direct_ratio]
                  [--trim topk]
                  [--bash-default-timeout-ms MS] [--bash-max-timeout-ms MS]
                  [--interactive]
"""
import shutil
import sys
import duckdb
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from runner import REPO_ROOT, run_task

TASK_NAME = "correlated_pairs"
TASK_DIR  = Path(__file__).parent

# ── Columns to drop ─────────────────────────────────────────────────────────
#
# Rule: remove every column whose NAME encodes a derivation. Two sources:
#
#   (1) Name patterns — extended totals, net rollups, tax-inclusive totals:
#         %ext_%   : ext_X = quantity * (per-unit X)        (pure redundancy)
#         %net_%   : net_paid / net_profit / net_loss        (sums of the above)
#         %_inc_%  : *_inc_tax / *_inc_ship*                 (rollup + tax/ship)
#
#   (2) Explicit extras — the computed taxes that dodge the name filter but are
#       the same animal as ext_tax (rate * amount):
#         *_return_tax
#
# Together: 36 (patterns) + 3 (return_tax) = 39 columns across the 6 fact /
# returns tables. The list is computed from information_schema at runtime so it
# stays exact across scale factors.

_DROP_NAME_PATTERNS = ("%ext_%", "%net_%", "%\\_inc\\_%")
_DROP_EXPLICIT      = ("sr_return_tax", "cr_return_tax", "wr_return_tax")


def _columns_to_drop(con) -> list[tuple[str, str]]:
    """Return [(table, column), ...] matching the derivation rule, ordered."""
    pattern_clause = " OR ".join(
        "column_name LIKE ? ESCAPE '\\'" for _ in _DROP_NAME_PATTERNS
    )
    explicit_clause = "column_name IN ({})".format(
        ",".join("?" for _ in _DROP_EXPLICIT)
    )
    rows = con.execute(
        f"""
        SELECT table_name, column_name
        FROM information_schema.columns
        WHERE ({pattern_clause}) OR ({explicit_clause})
        ORDER BY table_name, ordinal_position
        """,
        [*_DROP_NAME_PATTERNS, *_DROP_EXPLICIT],
    ).fetchall()
    return [(t, c) for t, c in rows]


def _drop_derived_columns(db_path: Path) -> None:
    con = duckdb.connect(str(db_path))
    try:
        targets = _columns_to_drop(con)
        print(f"[setup] Dropping {len(targets)} derived columns ...")
        for table, col in targets:
            con.execute(f'ALTER TABLE {table} DROP COLUMN {col}')
            print(f"  - {table}.{col}")
        # Verify nothing matching the rule survives.
        remaining = _columns_to_drop(con)
        assert not remaining, f"derived columns still present: {remaining}"
        print(f"  Done ({len(targets)} columns dropped, base is primitive-only).")
    finally:
        con.close()


# ── Correlation cover ──────────────────────────────────────────────────────
#
# After the 39 derived columns are gone, the surviving *primitive* columns still
# contain a handful of strong (|Spearman| > 0.8) within-table correlations. These
# are a minimum vertex cover of that correlation graph: dropping exactly one
# column per correlated pair clears every pair (the pairs are vertex-disjoint).
# Calendar/time-of-day columns are intentionally NOT counted as correlations.
#
#   wholesale_cost ~ list_price   (all 3 sales channels)  -> drop *_list_price
#   return_amt ~ refunded_cash    (all 3 return channels)  -> drop *_return_amt
#   wp_char_count ~ wp_link_count                          -> drop wp_link_count
#   i_current_price ~ i_wholesale_cost + the cross-table   -> drop i_wholesale_cost
#       (item cost propagates to fact *_wholesale_cost via the item_sk join;
#        dropping the item side severs that one known cross-table link by
#        construction, without searching for it)
#   ib_lower_bound ~ ib_upper_bound (~1.0, contiguous tiers) -> drop ib_lower_bound
#       (income_band has only 20 rows, below the audit's 50-row floor, so this
#        near-perfect pair was missed by the empirical scan; ib_upper_bound is
#        kept as the real income column the planted signal correlates with)
#
# Result: the cleaned base has ZERO within-table pairs above 0.8 and no
# cross-table price link — so the later planted pair is the only correlation.

_DROP_CORRELATED = [
    ("store_sales",     "ss_list_price"),
    ("catalog_sales",   "cs_list_price"),
    ("web_sales",       "ws_list_price"),
    ("store_returns",   "sr_return_amt"),
    ("catalog_returns", "cr_return_amount"),
    ("web_returns",     "wr_return_amt"),
    ("web_page",        "wp_link_count"),
    ("item",            "i_wholesale_cost"),
    ("income_band",     "ib_lower_bound"),
]


def _drop_correlated_columns(db_path: Path) -> None:
    con = duckdb.connect(str(db_path))
    try:
        print(f"[setup] Dropping {len(_DROP_CORRELATED)} correlation-cover columns ...")
        for table, col in _DROP_CORRELATED:
            con.execute(f'ALTER TABLE {table} DROP COLUMN {col}')
            print(f"  - {table}.{col}")
        print("  Done (no within-table pair > 0.8 remains).")
    finally:
        con.close()


# ── Synthesis ─────────────────────────────────────────────────────────────────
#
# Plant exactly ONE correlated pair — the only injected column. No decoys: the
# 377 surviving real columns already give a wide search space.
#
# Planted pair:  item.<SIGNAL_COL>  ~  income_band.ib_upper_bound
#   The signal is a product's WARRANTY LENGTH in months — a normal product spec
#   that blends with item's other attributes. It is generated from the
#   SALES-WEIGHTED AVERAGE household income recorded ON EACH SALE of the item,
#   reached by
#       item → store_sales → household_demographics → income_band
#   (3 join conditions, 4 tables): premium/durable goods carry longer warranties
#   and are bought more by higher-income households. The link is reasonable in
#   hindsight yet NOT inferable from the name, and warranty length carries no
#   strong prior about what it "should" correlate with, so a single dominant
#   correlation is unsurprising. Because we use the SALE-TIME household
#   (ss_hdemo_sk), the alternate path through the customer's CURRENT household
#   (c_current_hdemo_sk) lands on a different income and shows ~0 correlation —
#   only the sale-time path reveals the pair. Relationship is linear + Gaussian
#   noise tuned to Spearman ≈ TARGET_SPEARMAN (realistic scatter, not an identity).

SEED            = 20240608
SIGNAL_COL      = "i_warranty_months"     # re-prefixed in de-identification
TARGET_SPEARMAN = 0.90   # planted pair must dominate (≥0.85, vs ~0.72 next-highest)

# Per-item sales-weighted average buyer income — the 3-join / 4-table sale-time path.
_AVG_INCOME_SQL = """
    SELECT i.i_item_sk AS item_sk, AVG(ib.ib_upper_bound) AS avg_inc
    FROM item i
    JOIN store_sales ss             ON i.i_item_sk         = ss.ss_item_sk
    JOIN household_demographics hd  ON ss.ss_hdemo_sk      = hd.hd_demo_sk
    JOIN income_band ib             ON hd.hd_income_band_sk = ib.ib_income_band_sk
    GROUP BY i.i_item_sk
"""


def _inject_synthetic_correlation(db_path: Path) -> None:
    import numpy as np
    rng = np.random.default_rng(SEED)
    con = duckdb.connect(str(db_path))
    try:
        print("[setup] Injecting planted pair item.%s ~ income_band.ib_upper_bound ..." % SIGNAL_COL)
        # 1. target signal = sales-weighted avg buyer income per item
        inc_df = con.execute(_AVG_INCOME_SQL).df()
        items  = con.execute("SELECT i_item_sk AS item_sk FROM item").df()
        m   = items.merge(inc_df, on="item_sk", how="left")
        inc = m["avg_inc"].to_numpy(dtype=float)
        have = ~np.isnan(inc)

        # 2. X = standardized income + Gaussian noise, scaled so corr ≈ target.
        #    corr = 1/sqrt(1 + (sigma)^2)  →  sigma = sqrt(1/r^2 - 1)
        z = np.zeros(len(inc))
        z[have] = (inc[have] - inc[have].mean()) / inc[have].std()
        sigma = float(np.sqrt(1.0 / TARGET_SPEARMAN**2 - 1.0))
        x = np.empty(len(inc))
        x[have]  = z[have] + rng.normal(0.0, sigma, int(have.sum()))
        # items with no qualifying sales: independent noise (same spread), no signal
        x[~have] = rng.normal(0.0, np.sqrt(1.0 + sigma**2), int((~have).sum()))
        # map to a realistic warranty length in months (affine ⇒ corr unchanged;
        # clipping at the bounds is negligible)
        x = np.clip(np.round(30.0 + 9.0 * x), 3.0, 84.0).astype("int64")
        m["xval"] = x

        con.execute("CREATE TEMP TABLE _xmap AS SELECT * FROM m")
        con.execute(f"ALTER TABLE item ADD COLUMN {SIGNAL_COL} INTEGER")
        con.execute(
            f"UPDATE item SET {SIGNAL_COL} = _xmap.xval "
            f"FROM _xmap WHERE item.i_item_sk = _xmap.item_sk"
        )
        con.execute("DROP TABLE _xmap")
        print("  Added 1 signal column (the only injected column).")

        # 3. verify: planted pair strength + alternate path is dead
        full = con.execute(
            f"SELECT corr(i.{SIGNAL_COL}, t.avg_inc) "
            f"FROM item i JOIN ({_AVG_INCOME_SQL}) t ON i.i_item_sk = t.item_sk"
        ).fetchone()[0]
        alt = con.execute(f"""
            SELECT corr(i.{SIGNAL_COL}, s.avg_inc) FROM item i JOIN (
                SELECT ss.ss_item_sk AS item_sk, AVG(ib.ib_upper_bound) AS avg_inc
                FROM store_sales ss
                JOIN customer c                ON ss.ss_customer_sk    = c.c_customer_sk
                JOIN household_demographics hd ON c.c_current_hdemo_sk = hd.hd_demo_sk
                JOIN income_band ib            ON hd.hd_income_band_sk = ib.ib_income_band_sk
                GROUP BY ss.ss_item_sk
            ) s ON i.i_item_sk = s.item_sk
        """).fetchone()[0]
        print(f"  planted corr (3-join, sale-time ss_hdemo path) = {full:+.3f}")
        print(f"  alternate corr (customer current-hdemo path)   = {alt:+.3f}")
    finally:
        con.close()


# ── De-identification ─────────────────────────────────────────────────────────
#
# Re-skin the DB as a generic retail dataset by renaming identifiers only — data
# values are left untouched (they are realistic and meaningful as-is). Two steps:
#   • rename every table to a generic-retail name;
#   • re-prefix every column: swap the TPC-DS table prefix (ss_/i_/d_/…) for the
#     new table's prefix, keeping the descriptive stem AND the _sk suffix
#     (a generic surrogate-key convention, not a TPC-DS tell).
#   e.g.  store_sales.ss_sales_price → pos_transaction.ptx_sales_price
#         item.i_appeal_index        → product.prd_appeal_index   (the signal)
# Renaming cannot change any correlation, so the planted 0.90 pair is preserved.
# The only hard requirement: no literal 'tpcds' token anywhere. The old↔new map
# is written to TASK_DIR (never shipped to the agent) for grading.

TABLE_MAP = {
    "store_sales": "pos_transaction",   "catalog_sales": "mail_order",
    "web_sales": "online_order",        "store_returns": "pos_return",
    "catalog_returns": "mail_return",   "web_returns": "online_return",
    "item": "product",                  "customer": "client",
    "customer_address": "client_location", "customer_demographics": "client_profile",
    "household_demographics": "household_profile", "income_band": "income_tier",
    "date_dim": "calendar",             "time_dim": "clock",
    "store": "outlet",                  "call_center": "support_center",
    "catalog_page": "catalog_spread",   "web_page": "site_page",
    "web_site": "web_property",         "warehouse": "depot",
    "ship_mode": "delivery_method",     "reason": "return_reason",
    "promotion": "campaign",            "inventory": "stock_level",
}

_PREFIX = {
    "store_sales": "ss_", "catalog_sales": "cs_", "web_sales": "ws_",
    "store_returns": "sr_", "catalog_returns": "cr_", "web_returns": "wr_",
    "item": "i_", "customer": "c_", "customer_address": "ca_",
    "customer_demographics": "cd_", "household_demographics": "hd_",
    "income_band": "ib_", "date_dim": "d_", "time_dim": "t_", "store": "s_",
    "call_center": "cc_", "catalog_page": "cp_", "web_page": "wp_",
    "web_site": "web_", "warehouse": "w_", "ship_mode": "sm_", "reason": "r_",
    "promotion": "p_", "inventory": "inv_",
}

# New per-table column prefix (replaces the TPC-DS prefix; keeps original style).
NEW_PREFIX = {
    "pos_transaction": "ptx_", "mail_order": "mor_", "online_order": "onl_",
    "pos_return": "prt_", "mail_return": "mrt_", "online_return": "ort_",
    "product": "prd_", "client": "cli_", "client_location": "loc_",
    "client_profile": "prf_", "household_profile": "hh_", "income_tier": "inc_",
    "calendar": "cal_", "clock": "clk_", "outlet": "out_", "support_center": "sup_",
    "catalog_spread": "csp_", "site_page": "spg_", "web_property": "wpr_",
    "depot": "dep_", "delivery_method": "dlv_", "return_reason": "rsn_",
    "campaign": "cmp_", "stock_level": "stk_",
}


def _new_col(table: str, col: str) -> str:
    """Swap the TPC-DS prefix for the new table's prefix; keep stem and _sk."""
    p = _PREFIX.get(table, "")
    stem = col[len(p):] if (p and col.startswith(p)) else col
    return NEW_PREFIX[TABLE_MAP[table]] + stem


def _deidentify(db_path: Path):
    con = duckdb.connect(str(db_path))
    schema_map = {}   # {old_table: {"table": new_table, "columns": {old: new}}}
    try:
        print("[setup] De-identifying schema (rename tables + re-prefix columns) ...")
        tables = [r[0] for r in con.execute(
            "SELECT table_name FROM information_schema.tables ORDER BY table_name"
        ).fetchall()]

        # 1. build rename map, then rename columns, then tables (values untouched)
        for t in tables:
            cols = [r[0] for r in con.execute(
                "SELECT column_name FROM information_schema.columns "
                f"WHERE table_name = '{t}' ORDER BY ordinal_position"
            ).fetchall()]
            colmap = {c: _new_col(t, c) for c in cols}
            schema_map[t] = {"table": TABLE_MAP[t], "columns": colmap}
            for c, nc in colmap.items():
                if c != nc:
                    con.execute(f'ALTER TABLE {t} RENAME COLUMN {c} TO {nc}')
        for t in tables:
            con.execute(f'ALTER TABLE {t} RENAME TO {TABLE_MAP[t]}')

        # 2. assert no literal 'tpcds' token and no original table name survives
        ident = con.execute(
            "SELECT table_name, column_name FROM information_schema.columns"
        ).fetchall()
        for tn, cn in ident:
            assert "tpcds" not in (tn + cn).lower(), f"tpcds token: {tn}.{cn}"
            assert tn not in _PREFIX, f"original table name survived: {tn}"

        # 3. re-verify the planted correlation under the NEW names
        sm = schema_map
        def n(tbl, col): return sm[tbl]["columns"][col]
        q = f"""
            SELECT corr(p.{n('item',SIGNAL_COL)}, t.avg_inc) FROM {TABLE_MAP['item']} p
            JOIN (
              SELECT x.{n('store_sales','ss_item_sk')} AS item_id,
                     AVG(ib.{n('income_band','ib_upper_bound')}) AS avg_inc
              FROM {TABLE_MAP['store_sales']} x
              JOIN {TABLE_MAP['household_demographics']} h
                ON x.{n('store_sales','ss_hdemo_sk')} = h.{n('household_demographics','hd_demo_sk')}
              JOIN {TABLE_MAP['income_band']} ib
                ON h.{n('household_demographics','hd_income_band_sk')} = ib.{n('income_band','ib_income_band_sk')}
              GROUP BY x.{n('store_sales','ss_item_sk')}
            ) t ON p.{n('item','i_item_sk')} = t.item_id
        """
        corr = con.execute(q).fetchone()[0]
        print(f"  Renamed {len(tables)} tables, re-prefixed all columns.")
        print(f"  planted corr after de-identification = {corr:+.3f}  "
              f"(pair: {TABLE_MAP['item']}.{n('item',SIGNAL_COL)} ~ "
              f"{TABLE_MAP['income_band']}.{n('income_band','ib_upper_bound')})")
    finally:
        con.close()
    return schema_map


# ── Task setup ────────────────────────────────────────────────────────────────

# duckloop task prompts, keyed by the (materialize, parallel, sample, trim) axis
# selection. Only combinations wired below have a calibrated prompt; any other
# combination is unsupported until its task_duckloop_*.md is written and
# registered here.
_DUCKLOOP_PROMPTS: dict = {
}


def _resolve_duckloop_prompt(duckloop_cfg: dict | None) -> str:
    """Pick the duckloop task.md from the chosen axes; raise if unsupported."""
    cfg = duckloop_cfg or {}
    key = (cfg.get("materialize"), cfg.get("parallel"), cfg.get("sample"), cfg.get("trim"))
    md = _DUCKLOOP_PROMPTS.get(key)
    if md is None:
        supported = ", ".join(str(k) for k in _DUCKLOOP_PROMPTS) or "(none)"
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

    db_dst = project_dir / "db.duckdb"
    print(f"[setup] Copying {db_src.name} → db.duckdb ...")
    shutil.copy2(db_src, db_dst)          # copy; original stays untouched
    _drop_derived_columns(db_dst)         # strip derivation shortcuts (39 cols)
    _drop_correlated_columns(db_dst)      # clear residual >0.8 correlations (9 cols)
    _inject_synthetic_correlation(db_dst) # plant the one cross-table signal column
    schema_map = _deidentify(db_dst)      # rename tables + re-prefix columns

    # grading sidecar — kept in TASK_DIR, NEVER copied into the agent's project
    import json
    (TASK_DIR / "schema_map.json").write_text(json.dumps(schema_map, indent=2))

    # ── task description ───────────────────────────────────────────────────────
    if mode == "vanilla":
        task_src = TASK_DIR / f"task_vanilla_{vanilla_prompt}.md"
    else:
        # duckloop: the prompt is chosen by the materialize / parallel / sample
        # / trim axes.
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


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    run_task(
        task_name    = TASK_NAME,
        setup_fn     = setup,
        valid_modes  = ["vanilla", "duckloop"],
        result_files = ["correlation_discovery.py", "correlated_pairs.sql"],
        description  = __doc__,
    )
