#!/usr/bin/env python3
"""
Project setup for cust_fulfillment_analysis (functional dependency discovery).

Creates a project folder containing:
    db.duckdb        — copy of tpcds/databases/base_sf{sf}.duckdb with two
                       modifications applied to store_sales:

                       1. CLEANING. For every receipt (``ss_ticket_number`` group)
                          the per-ticket-constant foreign keys
                              ss_sold_date_sk, ss_sold_time_sk, ss_customer_sk,
                              ss_cdemo_sk, ss_hdemo_sk, ss_addr_sk, ss_store_sk
                          have their NULL values back-filled from the (unique)
                          non-NULL value that the rest of the receipt carries.
                          Every receipt holds at least one non-NULL value for each
                          of these keys, so after cleaning the seven columns
                          contain no NULLs.

                       Between cleaning and injection, any NULL determinant
                       *values* (store.s_number_employees, date_dim.d_dow,
                       customer.c_preferred_cust_flag) are filled with random
                       valid values drawn from each column's own existing values,
                       seeded for reproducibility, so the target needs no
                       defaulting.

                       2. INJECTION. A synthetic ``ss_cust_fulfillment`` column — a
                          per-receipt customer fulfillment score on a 1..10 scale.
                          It is functionally determined by three semantically
                          meaningful, cross-table, *actionable* attributes:
                              store.s_number_employees        (service supply)
                              date_dim.d_dow                  (crowding / demand)
                              customer.c_preferred_cust_flag  (loyalty tier)
                          The score is constant within a receipt: every line of a
                          ticket carries the same value (the customer rates the
                          visit, not each item line).

    task.md          — task description (vanilla or duckloop variant); the
                       target attribute is embedded directly in the markdown
    fd_determinant_template.sql
                     — SQL template referenced by task.md that the agent builds
                       its determinant answer from

When ``--mode duckloop`` is selected, ``runner.run_task`` additionally
assembles a ``duckloop/`` package and ``duckloop_readme.md`` into the
project directory based on the ``--materialize`` / ``--parallel`` /
``--sample`` / ``--trim`` flags. See ``tasks/runner.py``.

The ``--bash-default-timeout-ms`` / ``--bash-max-timeout-ms`` flags are
forwarded by ``runner`` into the project's ``.claude/settings.json``
``env`` — they set the per-command Bash timeout (also the
foreground→background push threshold) and the ceiling on a model-requested
timeout, respectively. Omit either to leave it at Claude Code's default.

The original base_sf{sf}.duckdb is never modified.

Usage:
    python run.py --mode <vanilla|duckloop> --sf <sf> --model <model> --run_id <id>
                  [--materialize temp_table|perm_table]
                  [--parallel batched]
                  [--sample multi_ratio|tunable_ratio|direct_ratio]
                  [--trim topk]
                  [--bash-default-timeout-ms MS] [--bash-max-timeout-ms MS]
                  [--interactive]
"""
import random
import shutil
import sys
import duckdb
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from runner import REPO_ROOT, run_task

TASK_NAME = "cust_fulfillment_analysis"
TASK_DIR  = Path(__file__).parent


# ── Synthesis ─────────────────────────────────────────────────────────────────
#
# Step 1 cleans store_sales; step 2 injects ss_cust_fulfillment, a per-receipt
# fulfillment score exactly determined by three cross-table, semantically
# meaningful, company-actionable attributes:
#   store.s_number_employees, date_dim.d_dow, customer.c_preferred_cust_flag
#
# The score is a small integer in 1..10 (a realistic customer rating). It is a
# many-to-one deterministic function of the three attributes, built so that each
# attribute materially moves the band (staffing +0..+4, crowding -0..-3, loyalty
# tier +0..+2, around a base of 4) and the value always lands in [1, 10] with no
# clamping:
#
#   score = 4
#         + LEAST(4, FLOOR((s_number_employees - 200) / 20))   -- staffing  +0..+4
#         - crowd_penalty(d_dow)                                -- crowding  -0..-3
#         + (2 if c_preferred_cust_flag = 'Y' else 0)           -- tier      +0..+2
#
#     min = 4 + 0 - 3 + 0 = 1      max = 4 + 4 - 0 + 2 = 10
#
# Before the score is computed, any NULL determinant *values* (a store with a NULL
# employee count, a customer with a NULL preferred flag) are filled with random
# valid values in their dimension tables, so no COALESCE defaulting is needed.
#
# Because all three determinants are constant within a receipt (verified on the
# base data), the score is computed once per ss_ticket_number and stamped onto
# every line of the ticket, so the FD holds at both receipt and row grain.

# Foreign keys that are constant within a receipt and get their per-ticket NULLs
# back-filled during cleaning. (ss_item_sk / ss_promo_sk are line-item grain and
# are intentionally left untouched.)
_CLEAN_FKS = [
    "ss_sold_date_sk", "ss_sold_time_sk", "ss_customer_sk",
    "ss_cdemo_sk", "ss_hdemo_sk", "ss_addr_sk", "ss_store_sk",
]

# Determinant *value* columns (in their dimension tables) that may themselves
# contain NULLs even after the store_sales foreign keys are cleaned — e.g. a store
# with a NULL employee count, or a customer with a NULL preferred flag. Each NULL
# is filled, IN THE DIMENSION TABLE (one value per store/date/customer, so the
# score stays constant per receipt), with a random pick from that column's own
# existing valid values. Listed as (table, primary_key, value_column).
_FILL_COLS = [
    ("store",    "s_store_sk",    "s_number_employees"),
    ("date_dim", "d_date_sk",     "d_dow"),
    ("customer", "c_customer_sk", "c_preferred_cust_flag"),
]

# Fixed RNG seed so the random fill — and therefore db.duckdb — is reproducible.
_FILL_SEED = 42


def _rebuild_store_sales_with_fulfillment(con) -> None:
    """Clean per-ticket NULL FKs and inject ss_cust_fulfillment in ONE streaming
    table rebuild (CREATE TABLE AS SELECT), instead of two full-table UPDATEs
    over store_sales.

    This is a pure efficiency change: the result is identical to the
    UPDATE-based path (verified byte-for-byte on sf1/sf10), but it avoids the
    large MVCC row-rewrites and disk spills that make two 288M-row UPDATEs
    intractable at sf100. Requires _fill_determinant_nulls to have run first, so
    the score reads non-NULL determinant values.

    Equivalence to the old path:
      * cleaned FK  = the receipt's single non-NULL value, i.e. MAX(fk) per ticket
        (COALESCE(v.fk, ss.fk) leaves NULL-ticket rows — of which there are none —
        unchanged, exactly as the old UPDATE's WHERE ss_ticket_number match did);
      * every other column is copied verbatim;
      * ss_cust_fulfillment is the same per-receipt formula, appended last.
    """
    print("[setup] Cleaning + injecting ss_cust_fulfillment (single-pass rebuild) ...")
    # 1) Per-ticket cleaned FK values (the receipt's single non-NULL value).
    max_cols = ", ".join(f"MAX({fk}) AS {fk}" for fk in _CLEAN_FKS)
    con.execute(
        f"CREATE TEMP TABLE _visit AS "
        f"SELECT ss_ticket_number, {max_cols} "
        f"FROM store_sales WHERE ss_ticket_number IS NOT NULL "
        f"GROUP BY ss_ticket_number"
    )
    # 2) One score per receipt from the cleaned FKs joined to the (already
    #    NULL-filled) determinant columns. No MAX/COALESCE needed: _visit is
    #    per-ticket and the dims are filled, so every value is non-NULL.
    con.execute("""
        CREATE TEMP TABLE _visit_score AS
        SELECT
            v.*,
            CAST(
                4
                + LEAST(4, FLOOR((s.s_number_employees - 200) / 20))
                - CASE d.d_dow
                      WHEN 0 THEN 3   -- Sunday   (weekend peak)
                      WHEN 6 THEN 3   -- Saturday (weekend peak)
                      WHEN 5 THEN 2   -- Friday
                      WHEN 4 THEN 1   -- Thursday
                      ELSE 0          -- Mon/Tue/Wed (quiet)
                  END
                + CASE WHEN c.c_preferred_cust_flag = 'Y' THEN 2 ELSE 0 END
            AS INTEGER) AS ss_cust_fulfillment
        FROM _visit v
        LEFT JOIN store    s ON v.ss_store_sk     = s.s_store_sk
        LEFT JOIN date_dim d ON v.ss_sold_date_sk = d.d_date_sk
        LEFT JOIN customer c ON v.ss_customer_sk  = c.c_customer_sk
    """)
    # 3) Rebuild store_sales in one streaming pass, preserving column order/types.
    cols = [r[0] for r in con.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_name = 'store_sales' ORDER BY ordinal_position"
    ).fetchall()]
    clean = set(_CLEAN_FKS)
    proj = [
        (f"COALESCE(v.{col}, ss.{col}) AS {col}" if col in clean else f"ss.{col} AS {col}")
        for col in cols
    ]
    proj.append("v.ss_cust_fulfillment AS ss_cust_fulfillment")
    select_list = ",\n            ".join(proj)
    con.execute(f"""
        CREATE TABLE _store_sales_new AS
        SELECT
            {select_list}
        FROM store_sales ss
        LEFT JOIN _visit_score v ON ss.ss_ticket_number = v.ss_ticket_number
    """)
    con.execute("DROP TABLE store_sales")
    con.execute("ALTER TABLE _store_sales_new RENAME TO store_sales")
    con.execute("DROP TABLE _visit_score")
    con.execute("DROP TABLE _visit")


def _fill_determinant_nulls(con) -> None:
    """Fill NULLs in the determinant *value* columns with a random valid value.

    Runs AFTER the foreign keys are cleaned and BEFORE the target is computed.
    The fill is applied in the dimension table (one value per store/date/customer),
    drawing uniformly from that column's own distinct existing non-NULL values, so
    every filled value is in-domain and the determinant stays constant per receipt.
    Seeded (``_FILL_SEED``) for reproducibility.
    """
    print("[setup] Filling NULL determinant values with random valid values ...")
    rng = random.Random(_FILL_SEED)
    for table, pk, col in _FILL_COLS:
        valid = [r[0] for r in con.execute(
            f"SELECT DISTINCT {col} FROM {table} WHERE {col} IS NOT NULL ORDER BY 1"
        ).fetchall()]
        null_keys = [r[0] for r in con.execute(
            f"SELECT {pk} FROM {table} WHERE {col} IS NULL ORDER BY {pk}"
        ).fetchall()]
        if not null_keys:
            print(f"  {table}.{col}: 0 NULLs — nothing to fill")
            continue
        if not valid:
            raise RuntimeError(f"{table}.{col} is entirely NULL — no valid value to sample")
        assignments = [(k, rng.choice(valid)) for k in null_keys]
        # Empty typed shell (LIMIT 0) so the map columns match the source types.
        con.execute(
            f"CREATE TEMP TABLE _fill_map AS "
            f"SELECT {pk} AS pk_val, {col} AS new_val FROM {table} LIMIT 0")
        con.executemany("INSERT INTO _fill_map VALUES (?, ?)", assignments)
        con.execute(
            f"UPDATE {table} AS d SET {col} = m.new_val "
            f"FROM _fill_map m WHERE d.{pk} = m.pk_val")
        con.execute("DROP TABLE _fill_map")
        print(f"  {table}.{col}: filled {len(null_keys)} NULL(s) "
              f"from {len(valid)} valid values")


def _inject_cust_fulfillment(db_path: Path) -> None:
    con = duckdb.connect(str(db_path))
    try:
        # Fill NULL determinant *values* in the dim tables first (seeded), then
        # clean the per-ticket FKs and stamp the per-receipt score in a single
        # streaming rebuild (no full-table UPDATEs / large spills).
        _fill_determinant_nulls(con)
        _rebuild_store_sales_with_fulfillment(con)

        # Sanity: the 7 cleaned FKs have no NULLs left.
        remaining = con.execute(
            "SELECT " + " + ".join(
                f"COUNT(*) FILTER (WHERE {fk} IS NULL)" for fk in _CLEAN_FKS
            ) + " FROM store_sales"
        ).fetchone()[0]
        if remaining:
            raise RuntimeError(
                f"cleaning left {remaining} NULL FK values (a receipt with an "
                f"all-NULL key?) — expected 0")

        lo, hi, ndv, n_null = con.execute(
            "SELECT MIN(ss_cust_fulfillment), MAX(ss_cust_fulfillment), "
            "COUNT(DISTINCT ss_cust_fulfillment), "
            "COUNT(*) FILTER (WHERE ss_cust_fulfillment IS NULL) FROM store_sales"
        ).fetchone()
        if n_null:
            raise RuntimeError(f"{n_null} rows have a NULL ss_cust_fulfillment — expected 0")
        if lo < 1 or hi > 10:
            raise RuntimeError(f"ss_cust_fulfillment out of range: {lo}..{hi} (expected 1..10)")
        print(f"  Done (ss_cust_fulfillment range {lo}..{hi}, {ndv} distinct levels).")
    finally:
        con.close()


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
    # ── database ───────────────────────────────────────────────────────────────
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not db_src.exists():
        raise FileNotFoundError(f"Database not found: {db_src}")

    db_dst = project_dir / "db.duckdb"
    print(f"[setup] Copying {db_src.name} → db.duckdb ...")
    shutil.copy2(db_src, db_dst)          # copy; original stays untouched
    _inject_cust_fulfillment(db_dst)      # clean + inject synthetic FD signal

    # ── task description ───────────────────────────────────────────────────────
    # The target attribute is embedded directly in the task markdowns, so no
    # separate target.txt is written.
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
    # NOTE: the duckloop hint (tasks/<task>/duckloop_hint.md) is appended by
    # runner.run_task AFTER the duckloop README, so it lands at the very end of
    # task.md (see the --duckloop block in runner.run_task). Do not append it
    # here, or it would sit in the middle (before the README).
    (project_dir / "task.md").write_text(text)

    # Copy the FD determinant SQL template (referenced by task.md as the artifact
    # the agent must build from).
    template_src = TASK_DIR / "fd_determinant_template.sql"
    if not template_src.exists():
        raise FileNotFoundError(f"Determinant template not found: {template_src}")
    shutil.copy2(template_src, project_dir / "fd_determinant_template.sql")


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    run_task(
        task_name    = TASK_NAME,
        setup_fn     = setup,
        valid_modes  = ["vanilla", "duckloop"],
        result_files = ["fd_determinant.sql"],
        description  = __doc__,
    )
