#!/usr/bin/env python3
"""
Generate a TPC-DS DuckDB database.

Usage:
    python generate_tpcds.py --ad_mode "clean" --scale_factor 1
    python generate_tpcds.py --fd_mode "ss_year_custedustat_hdincup_promodmail" --scale_factor 1

Exactly one of --ad_mode or --fd_mode must be specified (--ad_mode clean is the default
when neither is given).

ad_mode: loads the 24 base TPC-DS tables and materializes all 99 query results as
         named tables.  'clean' also writes per-query .sql files.
fd_mode: loads only the 24 base TPC-DS tables (no materialized views), then optionally
         adds a functional-dependency column to one table.
"""

import sys
import argparse
from pathlib import Path
import duckdb
import os

# Descriptive names summarizing the data content of each TPC-DS query result.
# Names are based on the standard TPC-DS query definitions (spec v2.13).
QUERY_TABLE_NAMES = {
    1:  "customer_store_refund_summary",
    2:  "web_catalog_weekly_sales_comparison",
    3:  "store_top_items_by_brand_and_category",
    4:  "customer_lifetime_value_by_channel",
    5:  "channel_net_profit_by_type",
    6:  "state_customers_above_avg_sales",
    7:  "demographics_avg_quantity_and_price",
    8:  "store_revenue_by_zip_code",
    9:  "warehouse_conditional_avg_sales",
    10: "customer_count_by_market_and_demographics",
    11: "customer_yearly_sales_web_vs_store",
    12: "web_items_revenue_by_category",
    13: "store_sales_by_education_and_state",
    14: "cross_category_item_sales_analysis",
    15: "catalog_sales_by_zip_and_category",
    16: "catalog_orders_by_ship_mode_and_county",
    17: "store_returns_analysis_by_item_and_store",
    18: "catalog_sales_by_gender_and_geography",
    19: "store_brand_sales_by_manager",
    20: "catalog_category_sales_by_month",
    21: "inventory_change_analysis_by_item",
    22: "avg_inventory_by_warehouse_and_item",
    23: "top_customers_cross_channel_purchases",
    24: "store_sales_net_profit_by_color",
    25: "store_catalog_sales_returns_by_item",
    26: "catalog_sales_by_coupon_and_category",
    27: "store_sales_by_education_and_state_b",
    28: "store_sales_by_list_price_range",
    29: "store_returns_duration_analysis",
    30: "customer_returns_by_state_web",
    31: "quarterly_web_store_sales_by_county",
    32: "catalog_excess_discount_revenue",
    33: "top_item_families_by_channel",
    34: "customer_count_by_store_ticket_size",
    35: "customer_demographics_by_state",
    36: "store_gross_margin_by_category",
    37: "item_price_range_and_returns_analysis",
    38: "unique_customers_across_all_channels",
    39: "monthly_inventory_variance_by_warehouse",
    40: "catalog_returns_effect_on_profit",
    41: "item_count_by_size_and_color",
    42: "store_electronics_sales_by_hour",
    43: "store_sales_by_gmt_offset",
    44: "store_top_and_bottom_items_by_revenue",
    45: "web_sales_by_zip_and_category",
    46: "store_sales_city_demographics_analysis",
    47: "store_brand_monthly_sales_ranking",
    48: "store_sales_quantity_by_education",
    49: "catalog_web_returns_net_loss_analysis",
    50: "store_returns_by_seasonal_period",
    51: "web_store_cumulative_sales_revenue",
    52: "store_brand_sales_december_analysis",
    53: "store_item_category_monthly_ranking",
    54: "catalog_web_customers_by_county",
    55: "store_brand_holiday_season_sales",
    56: "store_catalog_web_color_item_sales",
    57: "catalog_call_center_monthly_sales",
    58: "cross_channel_item_sales_comparison",
    59: "weekly_store_sales_by_day",
    60: "store_catalog_web_category_sales",
    61: "store_promotional_sales_ratio",
    62: "web_orders_pending_by_ship_time",
    63: "store_item_category_monthly_sales",
    64: "store_sales_customer_history_analysis",
    65: "store_item_revenue_vs_category_avg",
    66: "catalog_web_shipping_revenue_by_month",
    67: "store_item_quarterly_sales_ranking",
    68: "store_sales_by_city_demographics",
    69: "customer_channel_preference_by_geography",
    70: "store_sales_state_ranking",
    71: "store_catalog_web_item_hourly_revenue",
    72: "catalog_returns_by_warehouse_and_item",
    73: "store_customers_by_ticket_size_and_county",
    74: "customer_yearly_web_vs_store_sales",
    75: "item_return_to_sales_ratio_by_channel",
    76: "channel_sales_by_return_reason",
    77: "store_catalog_web_channel_profit_summary",
    78: "channel_sales_return_comparison",
    79: "top_store_customers_by_city",
    80: "channel_net_profit_comparison",
    81: "catalog_customer_returns_by_state",
    82: "high_inventory_items_by_category",
    83: "store_returns_by_reason_and_category",
    84: "customers_with_large_return_amounts",
    85: "web_returns_by_reason_and_demographics",
    86: "web_cumulative_sales_by_category",
    87: "customers_only_in_web_channel",
    88: "store_sales_count_by_hour_of_day",
    89: "store_sales_by_category_and_month",
    90: "web_to_store_sales_ratio_by_hour",
    91: "catalog_returns_by_call_center",
    92: "web_items_excess_discount_revenue",
    93: "store_returns_lost_sales_analysis",
    94: "web_orders_by_ship_date",
    95: "web_returns_by_state_and_reason",
    96: "store_sales_count_by_time_of_day",
    97: "exclusive_catalog_web_customers",
    98: "store_items_by_category_and_date",
    99: "catalog_orders_by_warehouse_and_ship_mode",
}


AD_MODES = {"clean", "swap_sm_carrier", "double_importo1_i_wholesale_cost"}
FD_MODES = {"clean", "ss_year_custedustat_hdincup_promodmail", "cs_csnetprof_ccdiv_cpcatalog_wsqft_cusalut"}


def apply_anomaly(con: duckdb.DuckDBPyConnection, ad_mode: str) -> None:
    if ad_mode == "clean":
        return
    if ad_mode == "swap_sm_carrier":
        print("Applying anomaly: swapping sm_carrier values for DHL <-> MSC in ship_mode...")
        con.execute("""
            UPDATE ship_mode
            SET sm_carrier = CASE sm_carrier
                WHEN 'DHL' THEN 'MSC'
                WHEN 'MSC' THEN 'DHL'
                ELSE sm_carrier
            END
            WHERE sm_carrier IN ('DHL', 'MSC')
        """)
        affected = con.execute(
            "SELECT COUNT(*) FROM ship_mode WHERE sm_carrier IN ('DHL', 'MSC')"
        ).fetchone()[0]
        print(f"  Done ({affected} rows now carry swapped values).")
    if ad_mode == "double_importo1_i_wholesale_cost":
        print("Applying anomaly: doubling i_wholesale_cost for items with brand='importoimporto #1'...")
        con.execute(
            "UPDATE item SET i_wholesale_cost = i_wholesale_cost * 2 WHERE i_brand = 'importoimporto #1'"
        )
        affected = con.execute(
            "SELECT COUNT(*) FROM item WHERE i_brand = 'importoimporto #1'"
        ).fetchone()[0]
        print(f"  Done ({affected} rows updated).")


def apply_fd(con: duckdb.DuckDBPyConnection, fd_mode: str) -> None:
    if fd_mode == "clean":
        return
    if fd_mode == "ss_year_custedustat_hdincup_promodmail":
        # ss_unknown = (century_index * 7) + edu_int
        # century_index = d_year / 100 - 19  (e.g. 1900s→0, 2000s→1, 2100s→2)
        # edu_int: Unknown=0, Advanced Degree=1, College=2, 2 yr Degree=3,
        #          4 yr Degree=4, Primary=5, Secondary=6
        print("Adding 'ss_unknown' column to store_sales (fd_mode: ss_year_custedustat_hdincup_promodmail)...")
        con.execute("ALTER TABLE store_sales ADD COLUMN ss_unknown VARCHAR DEFAULT ''")
        con.execute("""
            UPDATE store_sales
            SET ss_unknown = md5(CAST(CAST(
                CASE p_channel_dmail
                    WHEN 'None' THEN 3
                    WHEN 'N'   THEN 4
                    WHEN 'Y'   THEN 5
                    ELSE 3
                END * 343 +
                (d_year / 100 - 19) * 343 +
                (ib_upper_bound / 10000 / 7) * 49 +
                (ib_upper_bound / 10000 % 7) * 7 +
                CASE cd_education_status
                    WHEN 'Unknown'         THEN 0
                    WHEN 'Advanced Degree' THEN 1
                    WHEN 'College'         THEN 2
                    WHEN '2 yr Degree'     THEN 3
                    WHEN '4 yr Degree'     THEN 4
                    WHEN 'Primary'         THEN 5
                    WHEN 'Secondary'       THEN 6
                    ELSE 0
                END
            AS INTEGER) AS VARCHAR))
            FROM date_dim, customer_demographics, household_demographics, income_band, promotion
            WHERE ss_sold_date_sk = d_date_sk
              AND ss_cdemo_sk = cd_demo_sk
              AND ss_hdemo_sk = hd_demo_sk
              AND hd_income_band_sk = ib_income_band_sk
              AND ss_promo_sk = p_promo_sk
        """)
        count = con.execute(
            "SELECT COUNT(DISTINCT ss_unknown) FROM store_sales"
        ).fetchone()[0]
        print(f"  Done ({count} distinct ss_unknown categories).")
    if fd_mode == "cs_csnetprof_ccdiv_cpcatalog_wsqft_cusalut":
        # cs_unknown encodes 5 attributes, each bucketed into 0-7 (8-ary), combined as:
        #   net_profit_bucket * 8^4 + cc_division_bucket * 8^3
        #   + catalog_number_bucket * 8^2 + warehouse_sqft_bucket * 8 + salutation_bucket
        # net_profit_bucket:    (cs_net_profit + 10000) / 3750, clamped to [0, 7]
        # cc_division_bucket:   cc_division % 8
        # catalog_number_bucket: cp_catalog_number % 8
        # warehouse_sqft_bucket: w_warehouse_sq_ft / 150000, clamped to [0, 7]
        # salutation_bucket:    Mr.=0, Mrs.=1, Ms.=2, Miss=3, Dr.=4, Sir=5, else=6
        print("Adding 'cs_unknown' column to catalog_sales (fd_mode: cs_csnetprof_ccdiv_cpcatalog_wsqft_cusalut)...")
        con.execute("ALTER TABLE catalog_sales ADD COLUMN cs_unknown VARCHAR DEFAULT ''")
        con.execute("""
            UPDATE catalog_sales
            SET cs_unknown = md5(CAST(CAST(
                LEAST(7, GREATEST(0, CAST((cs_net_profit + 10000) / 3750 AS INTEGER))) * 4096 +
                (cc_division % 8) * 512 +
                (cp_catalog_number % 8) * 64 +
                LEAST(7, CAST(w_warehouse_sq_ft / 150000 AS INTEGER)) * 8 +
                CASE c_salutation
                    WHEN 'Mr.'  THEN 0
                    WHEN 'Mrs.' THEN 1
                    WHEN 'Ms.'  THEN 2
                    WHEN 'Miss' THEN 3
                    WHEN 'Dr.'  THEN 4
                    WHEN 'Sir'  THEN 5
                    ELSE 6
                END
            AS INTEGER) AS VARCHAR))
            FROM call_center, catalog_page, warehouse, customer
            WHERE cs_call_center_sk = cc_call_center_sk
              AND cs_catalog_page_sk = cp_catalog_page_sk
              AND cs_warehouse_sk = w_warehouse_sk
              AND cs_bill_customer_sk = c_customer_sk
        """)
        count = con.execute(
            "SELECT COUNT(DISTINCT cs_unknown) FROM catalog_sales"
        ).fetchone()[0]
        print(f"  Done ({count} distinct cs_unknown categories).")


def generate_tpcds_database(
    scale_factor: float,
    db_path: str,
    sql_dir: Path,
    ad_mode: str | None,
    fd_mode: str | None,
) -> None:
    if os.path.exists(db_path):
        print(
            f"Error: Database file '{db_path}' already exists. "
            "Please remove it first or choose a different path.",
            file=sys.stderr,
        )
        sys.exit(1)
    os.makedirs(os.path.dirname(db_path), exist_ok=True)

    mode_desc = f"ad_mode: {ad_mode}" if ad_mode is not None else f"fd_mode: {fd_mode}"
    print(f"Creating TPC-DS database at '{db_path}' (scale factor: {scale_factor}, {mode_desc})")

    con = duckdb.connect(db_path)

    print("Installing and loading TPC-DS extension...")
    con.execute("INSTALL tpcds")
    con.execute("LOAD tpcds")

    print(f"Generating TPC-DS tables (sf={scale_factor})...")
    con.execute(f"CALL dsdgen(sf={scale_factor})")
    print("Data generation complete.\n")

    if ad_mode is not None:
        store_queries = ad_mode == "clean"
        if store_queries:
            sql_dir.mkdir(parents=True, exist_ok=True)
            print(f"SQL files will be written to: {sql_dir}\n")

        queries = con.execute(
            "SELECT query_nr, query FROM tpcds_queries() ORDER BY query_nr"
        ).fetchall()
        print(f"Running {len(queries)} TPC-DS query instances and storing results...\n")

        success_count = 0
        fail_count = 0
        failures = []

        for query_nr, query_sql in queries:
            table_name = "materialized_" + QUERY_TABLE_NAMES.get(
                query_nr, f"tpcds_query_{query_nr:02d}_result"
            )

            if store_queries:
                (sql_dir / f"{table_name}.sql").write_text(query_sql, encoding="utf-8")

            print(f"  Q{query_nr:02d} -> {table_name} ... ", end="", flush=True)
            try:
                con.execute(f"CREATE OR REPLACE TABLE {table_name} AS\n{query_sql}")
                row_count = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
                print(f"{row_count:,} rows")
                success_count += 1
            except Exception as exc:
                msg = str(exc).split("\n")[0]
                print(f"FAILED: {msg}")
                failures.append((query_nr, table_name, msg))
                fail_count += 1

        print(f"\n{'='*60}")
        print(f"Results: {success_count} succeeded, {fail_count} failed")
        if failures:
            print("\nFailed queries:")
            for qnr, tname, err in failures:
                print(f"  Q{qnr:02d} ({tname}): {err}")

        apply_anomaly(con, ad_mode)

        if store_queries:
            print(f"SQL files written to: {sql_dir}/")
    else:
        apply_fd(con, fd_mode)

    print(f"\nDatabase saved to: {db_path}")
    con.close()


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Generate a TPC-DS DuckDB database. "
            "Use --ad_mode to also materialize all 99 query results; "
            "use --fd_mode to load only the 24 base tables and optionally add an FD column. "
            "Exactly one mode may be specified (default: --ad_mode clean)."
        )
    )
    parser.add_argument(
        "--scale_factor",
        type=float,
        required=True,
        help="TPC-DS scale factor (e.g. 1 = ~1 GB, 10 = ~10 GB)",
    )
    parser.add_argument(
        "--db_path",
        default=None,
        help=(
            "Output DuckDB file path. Defaults to 'sf<N>/tpcds_<mode>.duckdb' "
            "in the current directory."
        ),
    )
    parser.add_argument(
        "--sql_dir",
        default=None,
        help="Directory to write per-query .sql files (ad_mode clean only)",
    )
    parser.add_argument(
        "--ad_mode",
        default=None,
        choices=sorted(AD_MODES),
        help="Anomaly-detection mode. Options: " + ", ".join(sorted(AD_MODES)),
    )
    parser.add_argument(
        "--fd_mode",
        default=None,
        choices=sorted(FD_MODES),
        help="Functional-dependency mode (no materialized views). Options: " + ", ".join(sorted(FD_MODES)),
    )
    args = parser.parse_args()

    if args.ad_mode is not None and args.fd_mode is not None:
        print("Error: --ad_mode and --fd_mode are mutually exclusive.", file=sys.stderr)
        sys.exit(1)

    if args.ad_mode is None and args.fd_mode is None:
        args.ad_mode = "clean"

    if args.scale_factor <= 0:
        print("Error: scale_factor must be a positive number.", file=sys.stderr)
        sys.exit(1)

    mode_name = args.ad_mode if args.ad_mode is not None else args.fd_mode
    db_path = args.db_path or f"sf{args.scale_factor}/tpcds_{mode_name}.duckdb"
    sql_dir = args.sql_dir or f"sf{args.scale_factor}/queries"
    generate_tpcds_database(
        args.scale_factor, db_path, Path(sql_dir),
        ad_mode=args.ad_mode, fd_mode=args.fd_mode,
    )


if __name__ == "__main__":
    main()
