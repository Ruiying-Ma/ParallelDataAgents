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
                       table, ``target_view``, MATERIALIZED from a single hidden
                       SELECT over the (unmodified) base tables. It is a TABLE,
                       not a DuckDB VIEW, on purpose: a real VIEW would leak its
                       defining SQL through the catalog (``duckdb_views()``).
                       The agent sees only the result rows.
    task.md          — task description (vanilla or duckloop variant)

The agent's job: reconstruct the SQL that generates ``target_view`` exactly.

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
TARGET_TABLE = "target_view"

# ── The hidden generating SELECT ───────────────────────────────────────────────
#
# Product-line x customer-segment discount/response profile over FY2001 promoted
# store sales whose price covered the item's unit cost, keeping the gross-
# profitable segments. One row per (i_category, i_class, i_brand) x (cd_gender,
# cd_marital_status, cd_education_status) x (hd_buy_potential) cell, with
# customer/order counts, units, revenue, the weekend and coupon slices of that
# revenue, discount totals, average price, and the discount rate. store_sales
# (fact) joins five tables (item, customer_demographics, household_demographics,
# date_dim, promotion); date_dim projects no column (its filter is implicit), and
# promotion projects no column and carries no predicate — its inner join simply
# restricts to PROMOTED sales (non-null promo).
#
# Complexity WITHOUT any CTE or subquery, and predicates of VARIED shape:
#   * conditional aggregation — ``weekend_revenue`` / ``coupon_revenue`` are
#     SUM(...) FILTER (WHERE ...) over hidden per-row conditions (d_weekend='Y';
#     ss_coupon_amt>0) the agent must discover. FILTER over an empty group yields
#     NULL (kept as-is), so a CASE...ELSE 0 reconstruction would NOT match.
#   * a column-vs-column WHERE comparison — ss_sales_price >= i_wholesale_cost
#     (the sale covered the item's unit cost) — a different shape from the
#     ``col = constant`` filters, with no value to tune.
#   * a within-group aggregate-vs-aggregate HAVING — SUM(ss_net_paid) >
#     SUM(ss_ext_wholesale_cost) (revenue beat cost of goods) — no tuned constant.
# No ORDER BY / LIMIT: the view is the full filtered grouping
# (sf1: ~4.3k rows, sf10: ~19.7k).
VIEW_SQL = """
SELECT
    i.i_category                          AS i_category,
    i.i_class                             AS i_class,
    i.i_brand                             AS i_brand,
    cd.cd_gender                          AS cd_gender,
    cd.cd_marital_status                  AS cd_marital_status,
    cd.cd_education_status                AS cd_education_status,
    hd.hd_buy_potential                   AS hd_buy_potential,
    COUNT(DISTINCT ss.ss_customer_sk)                       AS num_customers,
    COUNT(DISTINCT ss.ss_ticket_number)                     AS num_orders,
    SUM(ss.ss_quantity)                                     AS units_sold,
    SUM(ss.ss_net_paid)                                     AS gross_revenue,
    SUM(ss.ss_net_paid) FILTER (WHERE d.d_weekend = 'Y')    AS weekend_revenue,
    SUM(ss.ss_net_paid) FILTER (WHERE ss.ss_coupon_amt > 0) AS coupon_revenue,
    SUM(ss.ss_ext_discount_amt)                             AS total_discount,
    AVG(ss.ss_sales_price)                                  AS avg_sales_price,
    SUM(ss.ss_ext_discount_amt) / SUM(ss.ss_ext_list_price) AS discount_rate
FROM store_sales ss
JOIN item i                    ON ss.ss_item_sk      = i.i_item_sk
JOIN customer_demographics cd  ON ss.ss_cdemo_sk     = cd.cd_demo_sk
JOIN household_demographics hd ON ss.ss_hdemo_sk     = hd.hd_demo_sk
JOIN date_dim d                ON ss.ss_sold_date_sk = d.d_date_sk
JOIN promotion p               ON ss.ss_promo_sk     = p.p_promo_sk
WHERE d.d_year = 2001
  AND ss.ss_sales_price >= i.i_wholesale_cost
GROUP BY i.i_category, i.i_class, i.i_brand,
         cd.cd_gender, cd.cd_marital_status, cd.cd_education_status, hd.hd_buy_potential
HAVING COUNT(DISTINCT ss.ss_customer_sk) >= 3
   AND SUM(ss.ss_net_paid) > SUM(ss.ss_ext_wholesale_cost)
""".strip()

# Structured description of the hidden pieces — grading sidecar only.
VIEW_META = {
    "target_table": TARGET_TABLE,
    "insight": ("Product-line x customer-segment discount/response profile over "
                "FY2001 promoted store sales whose price covered the item's unit "
                "cost, keeping gross-profitable segments: one row per product line "
                "(category/class/brand) x customer segment (gender/marital/"
                "education) x household buy-potential, with counts, units, "
                "revenue, the weekend/coupon revenue slices, discount totals/"
                "rate, and average price."),
    "fact_table": "store_sales",
    "ctes": [],
    "subqueries": [],
    "conditional_aggregations": [
        "weekend_revenue = SUM(ss_net_paid) FILTER (WHERE d_weekend = 'Y')",
        "coupon_revenue  = SUM(ss_net_paid) FILTER (WHERE ss_coupon_amt > 0)  "
        "(NULL for groups with no coupon/weekend sales — NOT 0)",
    ],
    "explicit_tables": ["store_sales", "item", "customer_demographics",
                        "household_demographics"],
    "implicit_tables": ["date_dim", "promotion (inner join only -> promoted sales)"],
    "join_keys": {
        "item":                   "ss_item_sk = i_item_sk",
        "customer_demographics":  "ss_cdemo_sk = cd_demo_sk",
        "household_demographics": "ss_hdemo_sk = hd_demo_sk",
        "date_dim":               "ss_sold_date_sk = d_date_sk",
        "promotion":              "ss_promo_sk = p_promo_sk (existence filter: promoted sales)",
    },
    "predicates": [
        "d_year = 2001                       (equality; implicit date_dim)",
        "ss_sales_price >= i_wholesale_cost  (column-vs-column comparison; sale covered unit cost)",
    ],
    "group_by": ["i_category", "i_class", "i_brand",
                 "cd_gender", "cd_marital_status", "cd_education_status",
                 "hd_buy_potential"],
    "having": [
        "COUNT(DISTINCT ss_customer_sk) >= 3                   (aggregate vs constant)",
        "SUM(ss_net_paid) > SUM(ss_ext_wholesale_cost)         (aggregate vs aggregate — segment is gross-profitable)",
    ],
    "order_by": None,
    "limit": None,
    "metric": "discount_rate = SUM(ss_ext_discount_amt) / SUM(ss_ext_list_price)",
}


def _materialize_target_view(db_path: Path) -> None:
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
    _materialize_target_view(db_dst)      # add the one mystery table (TPC-DS names kept)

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
