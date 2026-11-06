#!/usr/bin/env python3
"""
Project setup for view_reverse_engineering (reverse-engineer a SQL view).

A *view* — a wide, denormalized report produced by ONE SQL SELECT over a
relational schema — is the bread-and-butter artifact of spreadsheets and BI
tools. This task ships such a view (as data only) and asks the agent to recover
the SELECT that produced it.

The view answers a concrete question a real marketing/pricing analyst cares about:

    "Across our FY2001 promotions, how does each PRODUCT LINE sell to each
     CUSTOMER SEGMENT — volume, revenue (and the weekend / coupon slices of it),
     and discount depth — counting only sales that covered the item's unit cost,
     and keeping the segments that still turned a gross profit?"  —  i.e. a
     PRODUCT-LINE x CUSTOMER-SEGMENT DISCOUNT/RESPONSE PROFILE over FY2001 promoted
     store sales priced at or above unit cost, restricted to statistically
     meaningful, gross-profitable segments. One row per (product
     category/class/brand) x (gender/marital-status/education) x (household
     buy-potential) cell, with customer/order counts, units, revenue, its weekend-
     and coupon-driven slices, total discount, average price, and the discount
     rate. This is exactly the kind of segmentation table a pricing or CRM team
     builds to decide who to discount, on what, and how deeply.

Creates a project folder containing:
    db.duckdb        — copy of tpcds/databases/base_sf{sf}.duckdb with ONE extra
                       table, ``sales_profile``, MATERIALIZED from a single hidden
                       SELECT over the (unmodified) base tables. It is a TABLE,
                       not a DuckDB VIEW, on purpose: a real VIEW would leak its
                       defining SQL through the catalog (``duckdb_views()``).
                       The agent sees only the result rows.
    task.md          — task description (vanilla or duckloop variant)

The agent's job: reconstruct the SQL that generates ``sales_profile`` exactly.

Why this is hard-but-solvable (deep, but not a guessable top-N)
--------------------------------------------------------------
The view's COLUMN NAMES are descriptive, so the projection, the aggregation
functions, and the *explicit* dimension tables are largely readable off the
schema:
    i_category, i_class, i_brand            -> item
    cd_gender, cd_marital_status, cd_education_status -> customer_demographics
    hd_buy_potential                        -> household_demographics
    num_customers     -> COUNT(DISTINCT ss_customer_sk)  }
    num_orders        -> COUNT(DISTINCT ss_ticket_number) } store_sales (fact)
    units_sold        -> SUM(ss_quantity)                }
    gross_revenue     -> SUM(ss_net_paid)                }
    weekend_revenue   -> SUM(ss_net_paid) FILTER (WHERE d_weekend = 'Y')
    coupon_revenue    -> SUM(ss_net_paid) FILTER (WHERE ss_coupon_amt > 0)
    total_discount    -> SUM(ss_ext_discount_amt)        }
    avg_sales_price   -> AVG(ss_sales_price)             }
    discount_rate     -> SUM(ss_ext_discount_amt)/SUM(ss_ext_list_price)
But the result is NOT a small top-N the agent can load into context and pattern-
match (an earlier design was — and was cracked in ~6 min: top row -> tiny
channel x year sweep -> single decimal-column sweep). There is no LIMIT and no
single anchor row; the agent must reconstruct the FULL aggregation (~4.3k rows at
sf1, ~19.7k at sf10) and match it exactly. The query uses NO CTE and NO subquery,
yet its filters and measures are NOT all the easy ``col op value`` form. The
hidden pieces (the search space):
    1. JOINS          store_sales (fact) joined to FIVE tables: item (ss_item_sk),
                      customer_demographics (ss_cdemo_sk), household_demographics
                      (ss_hdemo_sk), date_dim (ss_sold_date_sk), and promotion
                      (ss_promo_sk). The promotion join carries NO predicate and
                      projects nothing — its inner join is itself the filter,
                      restricting to PROMOTED sales; nothing in the schema reveals
                      it is involved.
    2. WHERE preds, of TWO DIFFERENT shapes:
                        d_year = 2001                       (equality; implicit
                          date_dim — no column projected)
                        ss_sales_price >= i_wholesale_cost  (column-vs-column
                          comparison — the sale covered the item's unit cost; no
                          literal to tune)
    3. GROUP BY grain the seven dimension columns above (product line x customer
                      segment x buy-potential).
    4. CONDITIONAL AGGREGATION — two measures are SUM(...) FILTER (WHERE ...) over
                      hidden per-row conditions the agent must discover:
                        weekend_revenue = SUM(ss_net_paid) FILTER (WHERE
                                          d_weekend = 'Y')
                        coupon_revenue  = SUM(ss_net_paid) FILTER (WHERE
                                          ss_coupon_amt > 0)
                      FILTER over an empty group returns NULL (kept as-is), so a
                      CASE...ELSE 0 reconstruction would NOT match.
    5. TWO HAVING preds, independent, both binding, of DIFFERENT forms:
                        COUNT(DISTINCT ss_customer_sk) >= 3  (aggregate vs
                          constant — segment is statistically meaningful), and
                        SUM(ss_net_paid) > SUM(ss_ext_wholesale_cost)
                          (aggregate vs aggregate — segment stayed gross-profitable
                          despite promotional discounting; no tuned constant).
                      The first is recoverable from the view's min(num_customers)
                      = 3; the second is a comparison of two whole totals.
    6. discount_rate's DENOMINATOR, SUM(ss_ext_list_price), is itself not
                      projected, so the rate is not a ratio of two visible columns.
    (No ORDER BY / LIMIT — the view is the complete filtered grouping.)

Provable novelty vs. TPC-DS
---------------------------
The generating SELECT (below) is intentionally UNLIKE any of the 99 TPC-DS
queries in tpcds/sqls. No query groups by i_brand together with any customer
demographic, and the only query that even joins store_sales + customer_demo-
graphics + household_demographics + promotion is q64 (an 18-table self-join at
product/store/address grain — unrelated). The nearest demographic queries differ
in shape:
    q35  is a customer-demographics census over customer/address/demographics
         with EXISTS subqueries — no item, no promotion, no sales measures.
    q10/q69 likewise COUNT customers by a few demographic columns; no product
         grain, no promotion, no discount measures.
    q72  uses hd_buy_potential and cd_marital_status as FILTERS (not grouping) in
         a CATALOG-sales inventory/promo-lag query grouped by (item_desc,
         warehouse, week).
This view's grain (product line x full demographic segment x buy-potential), its
weekend/coupon conditional-aggregation measures, its FY2001 promoted-and-cost-
covering sales slice, and its gross-profitability HAVING appear in no benchmark
query, so a memorized benchmark helps nothing.

The original base_sf{sf}.duckdb is never modified (we mutate the copy). The
ground-truth SQL is written to TASK_DIR as a grading sidecar and is NEVER copied
into the agent's project.

Usage:
    python run.py --mode <vanilla|duckloop> --sf <sf> --model <model> --run_id <id>
                  [--materialize temp_table|perm_table]
                  [--parallel batched]
                  [--sample multi_ratio|tunable_ratio|direct_ratio]
                  [--trim topk]
                  [--bash-default-timeout-ms MS] [--bash-max-timeout-ms MS]
                  [--interactive]
"""
import json
import shutil
import sys
import duckdb
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from runner import REPO_ROOT, run_task

TASK_NAME = "view_reverse_engineering"
TASK_DIR  = Path(__file__).parent

# Name of the materialized mystery table the agent must reverse-engineer.
# Substituted into the task.md / task_vanilla.md {{target}} placeholder.
TARGET_TABLE = "sales_profile"

# ── The hidden generating SELECT ───────────────────────────────────────────────
#
# Based on TPC-DS q07 — adjusted step by step.
# Average promoted-item response for a customer micro-segment: for single,
# college-educated male shoppers, the mean quantity / list price / coupon amount /
# sales price of PROMOTED store-sales items in FY2000, one row per item. store_sales
# (fact) inner-joins four tables (customer_demographics, date_dim, item, promotion)
# in the classic comma-join + WHERE-equality style; promotion is filtered to
# non-direct-mail promos (p_channel_dmail = 'N') — the only promotion channel flag
# that actually varies (the others are constant 'N'), so it is a MEANINGFUL filter.
#
# Adjustments vs q07: aggregates ROUNDED to 2 dp and given meaningful short names
# (avg_qty, avg_list_price, avg_coupon, avg_sales_price); LIMIT dropped (full
# per-item grouping). GROUP-BY HARDNESS: the group key i_item_id is NOT projected —
# the grain (one row per item) must be inferred, not read off a column. A leading
# `id` = ROW_NUMBER() OVER (ORDER BY the four aggregate columns) is prepended as a
# positional row key (1..N): it is derivable purely from the VISIBLE aggregates (so
# it does NOT leak i_item_id) and is the join key the scorer uses to align rows.
# Ties on the four aggregates are harmless — tied rows are identical, so any id
# permutation among them compares equal.
VIEW_SQL = """
SELECT ROW_NUMBER() OVER (ORDER BY round(avg(ss_quantity), 2),
                                   round(avg(ss_list_price), 2),
                                   round(avg(ss_coupon_amt), 2),
                                   round(avg(ss_sales_price), 2)) AS id,
       round(avg(ss_quantity), 2)    AS avg_qty,
       round(avg(ss_list_price), 2)  AS avg_list_price,
       round(avg(ss_coupon_amt), 2)  AS avg_coupon,
       round(avg(ss_sales_price), 2) AS avg_sales_price
FROM store_sales,
     customer_demographics,
     date_dim,
     item,
     promotion
WHERE ss_sold_date_sk = d_date_sk
  AND ss_item_sk = i_item_sk
  AND ss_cdemo_sk = cd_demo_sk
  AND ss_promo_sk = p_promo_sk
  AND cd_gender = 'M'
  AND cd_marital_status = 'S'
  AND cd_education_status = 'College'
  AND p_channel_dmail = 'N'
  AND d_year = 2000
GROUP BY i_item_id
ORDER BY id
""".strip()

# Structured description of the hidden pieces — grading sidecar only.
VIEW_META = {
    "target_table": TARGET_TABLE,
    "insight": ("Average promoted-item response for a customer micro-segment: for "
                "single, college-educated male shoppers, the mean quantity, list "
                "price, coupon amount, and sales price (each rounded to 2 dp) of "
                "promoted store-sales items in FY2000 — one row per item. The true "
                "grouping key i_item_id is NOT projected (infer it from the grain); "
                "a leading `id` column = ROW_NUMBER() over the four aggregate "
                "columns is a positional row key derivable from the visible "
                "aggregates (used by the scorer to align rows)."),
    "fact_table": "store_sales",
    "ctes": [],
    "subqueries": [],
    "conditional_aggregations": [],
    "explicit_tables": ["store_sales", "customer_demographics", "item", "promotion"],
    "implicit_tables": ["date_dim"],
    "join_keys": {
        "date_dim":               "ss_sold_date_sk = d_date_sk",
        "item":                   "ss_item_sk = i_item_sk",
        "customer_demographics":  "ss_cdemo_sk = cd_demo_sk",
        "promotion":              "ss_promo_sk = p_promo_sk",
    },
    "predicates": [
        "cd_gender = 'M'                                   (equality)",
        "cd_marital_status = 'S'                           (equality)",
        "cd_education_status = 'College'                   (equality)",
        "p_channel_dmail = 'N'                             (equality; the only promotion channel flag that varies)",
        "d_year = 2000                                     (equality; implicit date_dim)",
    ],
    "group_by": ["i_item_id  (NOT projected — hidden group key)"],
    "having": [],
    "order_by": ["id  (= ROW_NUMBER() OVER (ORDER BY avg_qty, avg_list_price, avg_coupon, avg_sales_price))"],
    "limit": None,
    "metric": ("avg_qty = round(avg(ss_quantity), 2), avg_list_price = round(avg(ss_list_price), 2), "
               "avg_coupon = round(avg(ss_coupon_amt), 2), avg_sales_price = round(avg(ss_sales_price), 2)"),
}


def _materialize_sales_profile(db_path: Path) -> None:
    con = duckdb.connect(str(db_path))
    try:
        print(f"[setup] Materializing hidden view as table '{TARGET_TABLE}' ...")
        con.execute(f"CREATE TABLE {TARGET_TABLE} AS {VIEW_SQL}")
        n_rows = con.execute(f"SELECT COUNT(*) FROM {TARGET_TABLE}").fetchone()[0]
        n_cols = len(con.execute(f"DESCRIBE {TARGET_TABLE}").fetchall())
        # Materialize as a TABLE, never a VIEW: assert the defining SQL did not
        # leak into the catalog where the agent could simply read it.
        leaked = con.execute(
            "SELECT COUNT(*) FROM duckdb_views() WHERE view_name = ?",
            [TARGET_TABLE],
        ).fetchone()[0]
        assert leaked == 0, f"{TARGET_TABLE} exists as a VIEW — definition would leak"
        print(f"  '{TARGET_TABLE}': {n_rows} rows x {n_cols} columns (no SQL in catalog).")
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
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"
    if not db_src.exists():
        raise FileNotFoundError(f"Database not found: {db_src}")

    db_dst = project_dir / "db.duckdb"
    print(f"[setup] Copying {db_src.name} -> db.duckdb ...")
    shutil.copy2(db_src, db_dst)          # copy; original stays untouched
    _materialize_sales_profile(db_dst)      # add the one mystery table (TPC-DS names kept)

    # grading sidecars — kept in TASK_DIR, NEVER copied into the agent's project
    (TASK_DIR / "ground_truth.sql").write_text(
        f"-- Ground truth: CREATE TABLE {TARGET_TABLE} AS\n{VIEW_SQL}\n"
    )
    (TASK_DIR / "view_meta.json").write_text(json.dumps(VIEW_META, indent=2))

    # ── task description ───────────────────────────────────────────────────────
    if mode == "vanilla":
        task_src = TASK_DIR / f"task_vanilla_{vanilla_prompt}.md"
    else:
        # duckloop: the prompt is chosen by the materialize / parallel / sample
        # / trim axes.
        task_src = TASK_DIR / _resolve_duckloop_prompt(duckloop_cfg)

    if not task_src.exists():
        raise FileNotFoundError(f"Task file not found: {task_src}")
    # Every task.md uses a {{target}} placeholder for the mystery table name.
    text = task_src.read_text().replace("{{target}}", TARGET_TABLE)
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
        result_files = ["reverse_engineer.py", "view_query.sql"],
        description  = __doc__,
    )
