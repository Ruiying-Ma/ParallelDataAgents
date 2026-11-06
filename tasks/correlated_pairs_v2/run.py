#!/usr/bin/env python3
"""
Project setup for correlated_pairs_v2 (correlated column-pair discovery;
correlated_pairs with a different DRIVER for the planted column, see "Synthesis").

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

TASK_NAME = "correlated_pairs_v2"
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
# correlated_pairs_v2 = correlated_pairs with the planted column's DRIVER changed; everything
# else (column drops, correlation cover, injected column name/type/range, de-identification,
# schema, prompts, metric, samples) is identical. Planted pair (v2):
#   store_sales.ss_extended_warranty_months ~ customer.c_age  (c_age replaces c_birth_year in place)
#   P: store_sales.ss_customer_sk = customer.c_customer_sk     (single FK->PK)
#   (de-identified: pos_transaction.ptx_extended_warranty_months ~ client.cli_age
#    via ptx_customer_sk = cli_customer_sk); positive: older customers buy longer warranties.
#   Chosen (2026-10-30) because pos_transaction x client is one of the most expensive
#   single-FK joins (largest fact x a dimension that grows with sf). The original cp pair
#   (warranty ~ cd_purchase_estimate) is ~0 here (age is independent of the demographic).
#   The comment block below describes the ORIGINAL cp design; the constants are v2's.
#
# Plant exactly ONE correlated pair — the only injected column — under the CORDS
# "pairing rule" model: a candidate is a triple (a1, a2, P) where a1, a2 are RAW
# native columns and P is either same-table/same-row or a SINGLE two-table FK->PK
# join predicate. No aggregation on either side.
#
# Planted pair:  store_sales.<SIGNAL_COL>  ~  customer_demographics.cd_purchase_estimate
#   Pairing rule P (the ONE natural single FK->PK equijoin between the two tables):
#       store_sales.ss_cdemo_sk = customer_demographics.cd_demo_sk
#   The signal is the EXTENDED-WARRANTY LENGTH in months purchased on a store sale
#   (a raw 0..36 integer, ss_extended_warranty_months): a higher-budget buyer
#   demographic (larger cd_purchase_estimate) tends to buy a longer extended
#   warranty. The link is reasonable in hindsight yet NOT inferable from the names,
#   relates two genuinely different quantities (a purchased add-on vs. a demographic
#   budget), and is actionable (upsell warranties to high-budget segments).
#   Relationship is linear + Gaussian noise tuned to |Pearson| ≈ TARGET_PEARSON.
#
#   Single natural pairing rule (no P "knob"): store_sales carries exactly ONE
#   customer-demographic FK (ss_cdemo_sk) — unlike catalog_sales/web_sales, which
#   split into bill_cdemo_sk / ship_cdemo_sk — so given (a1, a2) the pairing rule P
#   is unambiguous. The 2-hop path store_sales -> customer -> customer_demographics
#   is a chain of joins, not a single predicate, so it is not an alternative P.
#
#   The audit of the cleaned base (see _drop_correlated_columns) confirms that NO
#   other native/native pair — same-table OR single FK->PK — reaches |corr| ≥ 0.8,
#   so this planted pair is the unique strong correlation.

SEED           = 20240608
SIGNAL_TABLE   = "store_sales"
SIGNAL_COL     = "ss_extended_warranty_months"  # re-prefixed to ptx_ in de-identification
SIGNAL_FK      = "ss_customer_sk"                # the single, natural FK->PK equijoin to the driver
DRIVER_TABLE   = "customer"
DRIVER_COL     = "c_age"          # = AGE_REF_YEAR - c_birth_year (see _birth_year_to_age)
DRIVER_KEY     = "c_customer_sk"
DRIVER_SIGN    = 1.0    # older customers buy LONGER warranties
AGE_REF_YEAR   = 2003   # last year of TPC-DS sales; age = AGE_REF_YEAR - c_birth_year
TARGET_PEARSON = 0.93   # planted |Pearson|; lands ~0.93 after the 0..36 clip/round
SIGNAL_LO, SIGNAL_HI = 0, 36   # warranty-month range; center/amp derived below


def _birth_year_to_age(db_path: Path) -> None:
    """v2 only: turn customer.c_birth_year into a plain numeric attribute, customer.c_age
    (= AGE_REF_YEAR - c_birth_year), IN PLACE (same column position and INTEGER type; the
    birth year itself is removed, so no trivial age ~ birth_year pair exists). Agents treat
    birth-date parts as date columns and skip them; an age column is sweepable."""
    con = duckdb.connect(str(db_path))
    try:
        print(f"[setup] Converting customer.c_birth_year -> customer.c_age (= {AGE_REF_YEAR} - birth year) ...")
        con.execute(f"UPDATE customer SET c_birth_year = {AGE_REF_YEAR} - c_birth_year")
        con.execute("ALTER TABLE customer RENAME COLUMN c_birth_year TO c_age")
        lo, hi, nn = con.execute("SELECT min(c_age), max(c_age), count(c_age) FROM customer").fetchone()
        print(f"  c_age range {lo}..{hi} over {nn:,} customers")
    finally:
        con.close()


def _inject_extended_warranty(db_path: Path) -> None:
    """Inject the ONE planted native column and its single-FK correlation.

    Adds ``store_sales.ss_extended_warranty_months`` (INTEGER 0..36), generated per
    sale as  standardize(cd_purchase_estimate) + Gaussian noise  with
    ``sigma = sqrt(1/r^2 - 1)`` (so the row-level Pearson ≈ ``r``), then affine-mapped
    into [SIGNAL_LO, SIGNAL_HI]. Done fully in SQL (Box-Muller noise) so it scales to
    sf100 without pulling the multi-million-row fact into python. Sales with no
    customer demographic get independent noise of the same overall spread (so they
    do not stand out)."""
    import math
    r = TARGET_PEARSON
    sigma = math.sqrt(1.0 / r**2 - 1.0)
    inv_r = 1.0 / r
    center = (SIGNAL_LO + SIGNAL_HI) / 2.0
    amp = (SIGNAL_HI - SIGNAL_LO) / 4.5   # ~±2.25 sd of the signal fills the range
    con = duckdb.connect(str(db_path))
    try:
        print(f"[setup] Injecting planted pair {SIGNAL_TABLE}.{SIGNAL_COL} ~ "
              f"{DRIVER_TABLE}.{DRIVER_COL}\n"
              f"        via single FK {SIGNAL_TABLE}.{SIGNAL_FK} = {DRIVER_TABLE}.{DRIVER_KEY} ...")
        con.execute(f"ALTER TABLE {SIGNAL_TABLE} ADD COLUMN {SIGNAL_COL} INTEGER")
        mean, std = con.execute(
            f"SELECT avg({DRIVER_COL}), stddev_samp({DRIVER_COL}) "
            f"FROM {SIGNAL_TABLE} ss JOIN {DRIVER_TABLE} cd "
            f"ON ss.{SIGNAL_FK} = cd.{DRIVER_KEY}"
        ).fetchone()
        # Box-Muller draw ~ N(0,1) from two uniforms; +1e-12 guards ln(0).
        bm = "sqrt(-2*ln(random()+1e-12))*cos(2*pi()*random())"
        clip = f"greatest({SIGNAL_LO}, least({SIGNAL_HI}, cast(round("
        # matched rows: standardized driver + noise, affine-mapped into the range
        con.execute("SELECT setseed(0.42)")
        con.execute(f"""
            UPDATE {SIGNAL_TABLE} AS ss
            SET {SIGNAL_COL} = {clip}
                {center} + {amp} * ({DRIVER_SIGN} * ((cd.{DRIVER_COL} - {mean}) / {std}) + {sigma} * ({bm}))
            ) as integer)))
            FROM {DRIVER_TABLE} cd
            WHERE ss.{SIGNAL_FK} = cd.{DRIVER_KEY}
        """)
        # unmatched rows (NULL / dangling fk): independent noise, same overall spread
        con.execute("SELECT setseed(0.43)")
        con.execute(f"""
            UPDATE {SIGNAL_TABLE}
            SET {SIGNAL_COL} = {clip} {center} + {amp} * ({inv_r} * ({bm})) ) as integer)))
            WHERE {SIGNAL_COL} IS NULL
        """)
        print("  Added 1 signal column (the only injected column).")

        # verify: the intended correlation over the single natural FK join
        corr, n = con.execute(
            f"SELECT corr(ss.{SIGNAL_COL}, cd.{DRIVER_COL}), count(*) "
            f"FROM {SIGNAL_TABLE} ss JOIN {DRIVER_TABLE} cd ON ss.{SIGNAL_FK} = cd.{DRIVER_KEY}"
        ).fetchone()
        print(f"  planted |Pearson| ({SIGNAL_FK} FK) = {corr:+.3f} over {n:,} value-pairs")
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
    _birth_year_to_age(db_path)            # v2: c_birth_year -> c_age (in place)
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
