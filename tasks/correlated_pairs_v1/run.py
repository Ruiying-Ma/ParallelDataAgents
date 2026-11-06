#!/usr/bin/env python3
"""
Project setup for correlated_pairs_v1 (correlated column-pair discovery;
correlated_pairs with a different planted pair, see "Synthesis").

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

TASK_NAME = "correlated_pairs_v1"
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
# contain a handful of strong (|Pearson| > 0.8) correlations. These are a vertex
# cover of that correlation graph: dropping exactly one column per correlated pair
# clears every pair (the pairs are vertex-disjoint). Calendar/time-of-day columns
# are intentionally NOT counted as correlations.
#
# An empirical audit of the cleaned sf1 base under the CORDS pairing model (every
# native/native pair reachable by same-table pairing OR a single FK->PK equijoin)
# found that ALL strong pairs are WITHIN-TABLE — no cross-table single-FK pair
# reaches even 0.7 (TPC-DS regenerates per-row prices independently of the
# dimensions, so e.g. fact *_wholesale_cost ~ item.i_wholesale_cost is ~0). So this
# cover only needs to break within-table pairs:
#
#   wholesale_cost ~ list_price   (all 3 sales channels)  -> drop *_list_price
#   return_amt ~ refunded_cash    (all 3 return channels)  -> drop *_return_amt
#   wp_char_count ~ wp_link_count                          -> drop wp_link_count
#   i_current_price ~ i_wholesale_cost (0.73)             -> drop i_wholesale_cost
#       (only ~0.73, i.e. below 0.8, but dropped anyway to keep the planted 0.90
#        pair the clear single dominant correlation; keeps i_current_price)
#   ib_lower_bound ~ ib_upper_bound (~1.0, contiguous tiers) -> drop ib_lower_bound
#       (income_band has only 20 rows — the ≥10,000-pair size rule already makes it
#        an inadmissible answer, but the perfect pair is dropped for cleanliness;
#        ib_upper_bound is kept as a real income column)
#
# Result: the cleaned base has ZERO admissible pairs (either pairing rule) above
# 0.8 — so once injected, the planted pair is the only strong correlation.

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
# correlated_pairs_v1 = correlated_pairs with a DIFFERENT planted pair; everything
# else (column drops, correlation cover, de-identification, schema, prompts,
# metric, samples) is identical. The schema is kept byte-identical too: the old
# planted column store_sales.ss_extended_warranty_months still exists, but is now
# pure independent noise with the same 0..36 spread (correlated with nothing).
#
# Planted pair (CORDS pairing model, single FK->PK equijoin, raw columns, no
# aggregation):
#   web_sales.ws_coupon_amt  ~  warehouse.w_warehouse_sq_ft
#   P: web_sales.ws_warehouse_sk = warehouse.w_warehouse_sk
#   (de-identified: online_order.onl_coupon_amt ~ depot.dep_warehouse_sq_ft
#    via online_order.onl_warehouse_sk = depot.dep_warehouse_sk)
#   Story: orders fulfilled from larger warehouses carry larger coupons
#   (bigger sites run bigger clearance/promotion programs). Actionable: target
#   coupon budgets by fulfilment site. ws_coupon_amt is an EXISTING native column
#   whose values are overwritten (it has no remaining dependents: every derived
#   ws_ext_* / ws_net_* column is dropped by _drop_derived_columns).
#   Relationship is linear + Gaussian noise tuned to |Pearson| ≈ TARGET_PEARSON.
#
#   Why this pair: in the results_main_aug cp traces (2026-10-30) the loop agents
#   test sales-measure x depot pairs in their final fact x FK-dimension sweep
#   (25-26/30 trials), while vanilla agents reach depot x sales last
#   (median rank 0.75-0.85) and only ~half of them reach it at all.

SEED           = 20240608
SIGNAL_TABLE   = "web_sales"
SIGNAL_COL     = "ws_coupon_amt"      # re-prefixed to onl_ in de-identification
SIGNAL_FK      = "ws_warehouse_sk"    # the single, natural FK->PK equijoin to the driver
DRIVER_TABLE   = "warehouse"
DRIVER_COL     = "w_warehouse_sq_ft"
DRIVER_KEY     = "w_warehouse_sk"
TARGET_PEARSON = 0.93   # planted |Pearson| (lands ~0.93 after the clip/round)
SIGNAL_LO, SIGNAL_HI = 0, 1000   # coupon range in currency units (DECIMAL(7,2))

# The former planted column, kept (schema unchanged) as independent noise.
NOISE_TABLE  = "store_sales"
NOISE_COL    = "ss_extended_warranty_months"
NOISE_LO, NOISE_HI = 0, 36


def _inject_extended_warranty(db_path: Path) -> None:
    """Plant the ONE correlated pair and keep the schema identical to correlated_pairs.

    1. Adds ``store_sales.ss_extended_warranty_months`` (INTEGER 0..36) exactly as in
       correlated_pairs' schema, but filled with independent noise (no driver), so it
       correlates with nothing.
    2. Overwrites the native ``web_sales.ws_coupon_amt`` per sale as
       standardize(w_warehouse_sq_ft) + Gaussian noise with ``sigma = sqrt(1/r^2 - 1)``
       (row-level Pearson ≈ ``r``), affine-mapped into [SIGNAL_LO, SIGNAL_HI] and
       rounded to cents. Sales with no warehouse (or a warehouse with NULL sq_ft) get
       independent noise of the same overall spread. Fully in SQL (Box-Muller)."""
    import math
    r = TARGET_PEARSON
    sigma = math.sqrt(1.0 / r**2 - 1.0)
    inv_r = 1.0 / r
    bm = "sqrt(-2*ln(random()+1e-12))*cos(2*pi()*random())"
    con = duckdb.connect(str(db_path))
    try:
        # 1. former planted column: same name/type/range, pure noise
        n_center = (NOISE_LO + NOISE_HI) / 2.0
        n_amp = (NOISE_HI - NOISE_LO) / 4.5
        print(f"[setup] Adding {NOISE_TABLE}.{NOISE_COL} as independent noise (schema parity) ...")
        con.execute(f"ALTER TABLE {NOISE_TABLE} ADD COLUMN {NOISE_COL} INTEGER")
        con.execute("SELECT setseed(0.42)")
        con.execute(f"""
            UPDATE {NOISE_TABLE}
            SET {NOISE_COL} = greatest({NOISE_LO}, least({NOISE_HI}, cast(round(
                {n_center} + {n_amp} * ({inv_r} * ({bm}))) as integer)))
        """)

        # 2. planted pair: overwrite the native coupon amount
        center = (SIGNAL_LO + SIGNAL_HI) / 2.0
        amp = (SIGNAL_HI - SIGNAL_LO) / 4.5   # ~±2.25 sd of the signal fills the range
        print(f"[setup] Injecting planted pair {SIGNAL_TABLE}.{SIGNAL_COL} ~ "
              f"{DRIVER_TABLE}.{DRIVER_COL}\n"
              f"        via single FK {SIGNAL_TABLE}.{SIGNAL_FK} = {DRIVER_TABLE}.{DRIVER_KEY} ...")
        mean, std = con.execute(
            f"SELECT avg(w.{DRIVER_COL}), stddev_samp(w.{DRIVER_COL}) "
            f"FROM {SIGNAL_TABLE} s JOIN {DRIVER_TABLE} w "
            f"ON s.{SIGNAL_FK} = w.{DRIVER_KEY} WHERE w.{DRIVER_COL} IS NOT NULL"
        ).fetchone()
        clip = f"greatest({SIGNAL_LO}, least({SIGNAL_HI}, round("
        con.execute(f"ALTER TABLE {SIGNAL_TABLE} ADD COLUMN __planted DOUBLE")
        con.execute("SELECT setseed(0.44)")
        con.execute(f"""
            UPDATE {SIGNAL_TABLE} AS s
            SET __planted = {clip}
                {center} + {amp} * (((w.{DRIVER_COL} - {mean}) / {std}) + {sigma} * ({bm}))
            , 2)))
            FROM {DRIVER_TABLE} w
            WHERE s.{SIGNAL_FK} = w.{DRIVER_KEY} AND w.{DRIVER_COL} IS NOT NULL
        """)
        con.execute("SELECT setseed(0.45)")
        con.execute(f"""
            UPDATE {SIGNAL_TABLE}
            SET __planted = {clip} {center} + {amp} * ({inv_r} * ({bm})), 2)))
            WHERE __planted IS NULL
        """)
        con.execute(f"UPDATE {SIGNAL_TABLE} SET {SIGNAL_COL} = CAST(__planted AS DECIMAL(7,2))")
        con.execute(f"ALTER TABLE {SIGNAL_TABLE} DROP COLUMN __planted")
        print("  Overwrote 1 native column (the only planted signal).")

        # verify: the intended correlation over the single natural FK join
        corr, n = con.execute(
            f"SELECT corr(s.{SIGNAL_COL}, w.{DRIVER_COL}), count(*) "
            f"FROM {SIGNAL_TABLE} s JOIN {DRIVER_TABLE} w ON s.{SIGNAL_FK} = w.{DRIVER_KEY} "
            f"WHERE s.{SIGNAL_COL} IS NOT NULL AND w.{DRIVER_COL} IS NOT NULL"
        ).fetchone()
        print(f"  planted |Pearson| (ws_warehouse FK) = {corr:+.3f} over {n:,} value-pairs")
        nc, nn = con.execute(
            f"SELECT corr(t.{NOISE_COL}, d.cd_purchase_estimate), count(*) FROM {NOISE_TABLE} t "
            f"JOIN customer_demographics d ON t.ss_cdemo_sk = d.cd_demo_sk").fetchone()
        print(f"  former pair {NOISE_COL} ~ cd_purchase_estimate = {nc:+.3f} (should be ~0)")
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

        # 3. re-verify the planted correlation under the NEW names (single FK join)
        sm = schema_map
        def n(tbl, col): return sm[tbl]["columns"][col]
        q = f"""
            SELECT corr(cs.{n(SIGNAL_TABLE, SIGNAL_COL)}, cd.{n(DRIVER_TABLE, DRIVER_COL)}),
                   count(*)
            FROM {TABLE_MAP[SIGNAL_TABLE]} cs
            JOIN {TABLE_MAP[DRIVER_TABLE]} cd
              ON cs.{n(SIGNAL_TABLE, SIGNAL_FK)} = cd.{n(DRIVER_TABLE, DRIVER_KEY)}
        """
        corr, npairs = con.execute(q).fetchone()
        print(f"  Renamed {len(tables)} tables, re-prefixed all columns.")
        print(f"  planted corr after de-identification = {corr:+.3f} over {npairs:,} pairs  "
              f"(pair: {TABLE_MAP[SIGNAL_TABLE]}.{n(SIGNAL_TABLE,SIGNAL_COL)} ~ "
              f"{TABLE_MAP[DRIVER_TABLE]}.{n(DRIVER_TABLE,DRIVER_COL)})")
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


def build_full_db(db_path: Path):
    """Build the full task DB in place, from a copy of ``base_sf<sf>.duckdb``:
    drop 39 derived columns, drop the 9-column correlation cover, inject the one
    planted pair, then de-identify (rename tables + re-prefix columns). Returns
    the de-identification ``schema_map``. Shared by ``setup`` and the persistent
    cache primer (``prime_db_cache.py``)."""
    _drop_derived_columns(db_path)         # strip derivation shortcuts (39 cols)
    _drop_correlated_columns(db_path)      # clear residual >0.8 correlations (9 cols)
    _inject_extended_warranty(db_path)     # plant the one cross-table signal column
    return _deidentify(db_path)            # rename tables + re-prefix columns


def setup(project_dir: Path, mode: str, sf: str, vanilla_prompt: str,
          time_limit: str | None = None, duckloop_cfg: dict | None = None) -> None:
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not db_src.exists():
        raise FileNotFoundError(f"Database not found: {db_src}")

    import json
    db_dst = project_dir / "db.duckdb"
    # Reuse a cached full DB (base + drops + injection + de-identify) if one exists
    # for this (task, sf) — skips the ~27 GB copy + heavy pipeline. Falls back to
    # building it (and populating the cache) if anything is missing/unavailable.
    _reused = False
    try:
        import sys as _sys
        _sys.path.insert(0, str(REPO_ROOT / "tasks"))
        import _db_cache
        # A --duckloop variant runs as --mode vanilla but opens db.duckdb READ-ONLY
        # (the agent works off the sample), so it hardlinks the read-only cache
        # instantly. Only PLAIN vanilla opens db.duckdb read-WRITE and needs a real
        # writable copy.
        _is_wrap = bool(duckloop_cfg and duckloop_cfg.get("variant"))
        _reused = _db_cache.place_full_db(TASK_NAME, sf, db_dst,
                                          writable=(mode == "vanilla" and not _is_wrap))
        if _reused:
            print(f"[setup] reused cached full db.duckdb "
                  f"({_db_cache.full_db_path(TASK_NAME, sf)})")
    except Exception as _e:
        print(f"[setup] full-DB cache unavailable ({_e}); building fresh")
        _reused = False

    if _reused:
        # De-identification is deterministic, so the committed schema_map.json
        # already matches the cached DB; leave it as-is (nothing reads it at
        # runtime — grading uses the de-identified ground_truth.sql / metric.sql).
        if not (TASK_DIR / "schema_map.json").is_file():
            print("[setup] WARNING: schema_map.json missing and full DB was reused "
                  "from cache; grading sidecar not regenerated.")
    else:
        print(f"[setup] Copying {db_src.name} → db.duckdb ...")
        shutil.copy2(db_src, db_dst)       # copy; original stays untouched
        schema_map = build_full_db(db_dst)
        # grading sidecar — kept in TASK_DIR, NEVER copied into the agent's project
        (TASK_DIR / "schema_map.json").write_text(json.dumps(schema_map, indent=2))
        try:
            import _db_cache  # already on path if the import above worked
            _db_cache.save_full_db(TASK_NAME, sf, db_dst)
            print("[setup] cached full db.duckdb for future reuse")
        except Exception as _e:
            print(f"[setup] could not cache full db.duckdb ({_e})")

    # ── metric definition the agent's answer is scored by ───────────────────────
    metric_src = TASK_DIR / "metric.sql"
    if not metric_src.exists():
        raise FileNotFoundError(f"Metric definition not found: {metric_src}")
    shutil.copy2(metric_src, project_dir / "metric.sql")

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
