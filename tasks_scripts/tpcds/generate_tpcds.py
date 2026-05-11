#!/usr/bin/env python3
"""
Generate a TPC-DS DuckDB database.

Usage:
    # clean: 24 base tables only
    python generate_tpcds.py --scale_factor 1

    # anomaly-detection: 24 base tables + all 99 materialized query results + anomaly
    python generate_tpcds.py --scale_factor 1 --ad_mode ad1
    python generate_tpcds.py --scale_factor 1 --ad_mode ad2 --store_queries

    # functional-dependency: 24 base tables + one extra FD column
    python generate_tpcds.py --scale_factor 1 --fd_mode fd1
    python generate_tpcds.py --scale_factor 1 --fd_mode fd2
    python generate_tpcds.py --scale_factor 1 --fd_mode T3A0
    python generate_tpcds.py --scale_factor 1 --fd_mode T2A1
    python generate_tpcds.py --scale_factor 1 --fd_mode T4A0
    python generate_tpcds.py --scale_factor 1 --fd_mode T3A1
    python generate_tpcds.py --scale_factor 1 --fd_mode T5A0
    python generate_tpcds.py --scale_factor 1 --fd_mode T4A1
    python generate_tpcds.py --scale_factor 1 --fd_mode T4A1b

Modes:
    (none)   clean database — only the 24 original TPC-DS tables
    ad1      anomaly: swap sm_carrier DHL ↔ MSC in ship_mode
    ad2      anomaly: double i_wholesale_cost for brand 'importoimporto #1'
    fd1      FD column ss_unknown on store_sales (year, education, income band, promo dmail)
    fd2      FD column ss_visit_segment on store_sales (day of week, time shift, credit rating,
             buy potential, item size)
    T3A0     FD column ss_store_era_class on store_sales via store→date_dim
    T2A1     FD column web_launch_cohort on web_site via date_dim
    T4A0     FD column ss_customer_spend_tier on store_sales via customer→hh_demo→income_band
    T3A1     FD column wp_audience_segment on web_page via customer→customer_address
    T5A0     FD column ws_offer_eligibility on web_sales via web_page→customer→hh_demo→income_band
    T4A1     FD column wp_content_value_tier on web_page via customer→hh_demo→income_band
    T4A1b    FD column ss_service_tier on store_sales via customer→hh_demo→income_band (quantity × income upper bound)

Flags:
    --store_queries   write per-query .sql files to --sql_dir (requires --ad_mode)

A shared clean base database (sf<N>/tpcds_base.duckdb) is created once and copied for
each mode, so the expensive data-generation step only runs once per scale factor.
"""

import sys
import shutil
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


AD_MODES = {
    "ad1": "swap sm_carrier DHL ↔ MSC in ship_mode",
    "ad2": "double i_wholesale_cost for items with brand='importoimporto #1'",
}
FD_MODES = {
    "fd1":  "add ss_loyalty_level FD column to store_sales (year, education status, income band, promo dmail)",
    "fd2":  "add ss_visit_segment FD column to store_sales (day of week, time shift, credit rating, buy potential, item size)",
    "T3A0": "add ss_store_era_class to store_sales via store→date_dim (market_id × closed year)",
    "T2A1": "add web_launch_cohort to web_site via date_dim (market tier × launch half-year)",
    "T4A0": "add ss_customer_spend_tier to store_sales via customer→hh_demo→income_band (preferred flag × buy potential × income)",
    "T3A1": "add wp_audience_segment to web_page via customer→customer_address (char_count × birth year × location type)",
    "T5A0": "add ws_offer_eligibility to web_sales via web_page→customer→hh_demo→income_band (page type × preferred flag × vehicle count × income)",
    "T4A1": "add wp_content_value_tier to web_page via customer→hh_demo→income_band (char_count × birth year × dep count × income)",
    "T4A1b": "add ss_service_tier to store_sales via customer→hh_demo→income_band (quantity × income upper bound)",
}
CLEAN_DB_FILENAME = "tpcds_base.duckdb"


def ensure_clean_db(scale_factor: float, clean_db_path: str) -> None:
    """Ensure a clean TPC-DS base database (24 tables only) exists at clean_db_path."""
    if os.path.exists(clean_db_path):
        print(f"Clean base database found at '{clean_db_path}', skipping generation.")
        return

    print(f"Creating clean TPC-DS base database at '{clean_db_path}' (scale factor: {scale_factor})")
    parent = os.path.dirname(clean_db_path)
    if parent:
        os.makedirs(parent, exist_ok=True)

    con = duckdb.connect(clean_db_path)
    print("Installing and loading TPC-DS extension...")
    con.execute("INSTALL tpcds")
    con.execute("LOAD tpcds")
    print(f"Generating TPC-DS tables (sf={scale_factor})...")
    con.execute(f"CALL dsdgen(sf={scale_factor})")
    print("Base data generation complete.\n")
    con.close()


def apply_anomaly(con: duckdb.DuckDBPyConnection, ad_mode: str) -> None:
    if ad_mode == "ad1":
        print(f"Applying anomaly ad1: {AD_MODES['ad1']}...")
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
    if ad_mode == "ad2":
        print(f"Applying anomaly ad2: {AD_MODES['ad2']}...")
        con.execute(
            "UPDATE item SET i_wholesale_cost = i_wholesale_cost * 2 WHERE i_brand = 'importoimporto #1'"
        )
        affected = con.execute(
            "SELECT COUNT(*) FROM item WHERE i_brand = 'importoimporto #1'"
        ).fetchone()[0]
        print(f"  Done ({affected} rows updated).")


def apply_fd(con: duckdb.DuckDBPyConnection, fd_mode: str) -> None:
    if fd_mode == "fd1":
        print(f"Applying fd1: {FD_MODES['fd1']}...")
        con.execute("ALTER TABLE store_sales ADD COLUMN ss_loyalty_level INTEGER DEFAULT 0")
        # Step 1: compute formula for ALL rows via LEFT JOINs.
        # COALESCE gives NULL-FK rows a fixed default contribution so that every
        # (cd_education_status, ib_upper_bound, d_year, p_channel_dmail) group —
        # including NULL groups — maps to exactly one formula value.  The original
        # inner-join approach skipped unmatched rows and defaulted them to 1 in
        # Step 3, which collided with formula-computed 1s when the test query used
        # LEFT JOIN and both sources landed in the same NULL group.
        con.execute("""
            CREATE TEMP TABLE _ss_formula AS
            SELECT
                ss.rowid AS _rowid,
                CAST(
                    CASE COALESCE(p.p_channel_dmail, 'None')
                        WHEN 'None' THEN 3
                        WHEN 'N'   THEN 4
                        WHEN 'Y'   THEN 5
                        ELSE 3
                    END * 343 +
                    (COALESCE(d.d_year, 2000) / 100 - 19) * 343 +
                    (COALESCE(ib.ib_upper_bound, 0) / 10000 / 7) * 49 +
                    (COALESCE(ib.ib_upper_bound, 0) / 10000 % 7) * 7 +
                    CASE COALESCE(cd.cd_education_status, 'Unknown')
                        WHEN 'Unknown'         THEN 0
                        WHEN 'Advanced Degree' THEN 1
                        WHEN 'College'         THEN 2
                        WHEN '2 yr Degree'     THEN 3
                        WHEN '4 yr Degree'     THEN 4
                        WHEN 'Primary'         THEN 5
                        WHEN 'Secondary'       THEN 6
                        ELSE 0
                    END
                AS INTEGER) AS formula_val
            FROM store_sales ss
            LEFT JOIN date_dim d              ON ss.ss_sold_date_sk = d.d_date_sk
            LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk     = cd.cd_demo_sk
            LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk    = hd.hd_demo_sk
            LEFT JOIN income_band ib           ON hd.hd_income_band_sk = ib.ib_income_band_sk
            LEFT JOIN promotion p              ON ss.ss_promo_sk     = p.p_promo_sk
        """)
        con.execute("""
            UPDATE store_sales
            SET ss_loyalty_level = f.formula_val
            FROM _ss_formula f
            WHERE store_sales.rowid = f._rowid
        """)
        con.execute("DROP TABLE _ss_formula")
        # Step 2: remap sparse formula values to contiguous 1..N via random dense rank.
        con.execute("""
            UPDATE store_sales
            SET ss_loyalty_level = mapping.new_level
            FROM (
                SELECT raw_val,
                       ROW_NUMBER() OVER (ORDER BY RANDOM()) AS new_level
                FROM (
                    SELECT DISTINCT ss_loyalty_level AS raw_val
                    FROM store_sales
                ) t
            ) mapping
            WHERE store_sales.ss_loyalty_level = mapping.raw_val
        """)
        count = con.execute(
            "SELECT COUNT(DISTINCT ss_loyalty_level) FROM store_sales"
        ).fetchone()[0]
        print(f"  Done ({count} distinct ss_loyalty_level values).")
    if fd_mode == "fd2":
        print(f"Applying fd2: {FD_MODES['fd2']}...")
        con.execute("ALTER TABLE store_sales ADD COLUMN ss_visit_segment INTEGER DEFAULT 0")
        # Step 1: compute formula for ALL rows via LEFT JOINs.
        # COALESCE gives NULL-FK rows a fixed default contribution so that every
        # (d_day_name, t_shift, cd_credit_rating, hd_buy_potential, i_size) group
        # maps to exactly one formula value regardless of LEFT/INNER JOIN in test queries.
        # Formula encodes 5 attributes as 8-ary digits (buckets 0–7):
        #   day_bucket * 8^4 + shift_bucket * 8^3 + credit_bucket * 8^2
        #   + buy_potential_bucket * 8 + size_bucket
        con.execute("""
            CREATE TEMP TABLE _ss_visit_formula AS
            SELECT
                ss.rowid AS _rowid,
                CAST(
                    CASE COALESCE(d.d_day_name, 'Monday')
                        WHEN 'Monday'    THEN 0
                        WHEN 'Tuesday'   THEN 1
                        WHEN 'Wednesday' THEN 2
                        WHEN 'Thursday'  THEN 3
                        WHEN 'Friday'    THEN 4
                        WHEN 'Saturday'  THEN 5
                        WHEN 'Sunday'    THEN 6
                        ELSE 0
                    END * 4096 +
                    CASE COALESCE(t.t_shift, 'first')
                        WHEN 'first'  THEN 0
                        WHEN 'second' THEN 1
                        WHEN 'third'  THEN 2
                        ELSE 0
                    END * 512 +
                    CASE COALESCE(cd.cd_credit_rating, 'Unknown')
                        WHEN 'Good'      THEN 0
                        WHEN 'High Risk' THEN 1
                        WHEN 'Low Risk'  THEN 2
                        WHEN 'Unknown'   THEN 3
                        ELSE 3
                    END * 64 +
                    CASE COALESCE(hd.hd_buy_potential, 'Unknown')
                        WHEN '0-500'      THEN 0
                        WHEN '501-1000'   THEN 1
                        WHEN '1001-5000'  THEN 2
                        WHEN '5001-10000' THEN 3
                        WHEN '>10000'     THEN 4
                        WHEN 'Unknown'    THEN 5
                        ELSE 5
                    END * 8 +
                    CASE COALESCE(i.i_size, 'N/A')
                        WHEN 'N/A'         THEN 0
                        WHEN 'economy'     THEN 1
                        WHEN 'extra large' THEN 2
                        WHEN 'large'       THEN 3
                        WHEN 'medium'      THEN 4
                        WHEN 'petite'      THEN 5
                        WHEN 'small'       THEN 6
                        ELSE 0
                    END
                AS INTEGER) AS formula_val
            FROM store_sales ss
            LEFT JOIN date_dim d              ON ss.ss_sold_date_sk = d.d_date_sk
            LEFT JOIN time_dim t              ON ss.ss_sold_time_sk = t.t_time_sk
            LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk    = cd.cd_demo_sk
            LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk   = hd.hd_demo_sk
            LEFT JOIN item i                  ON ss.ss_item_sk      = i.i_item_sk
        """)
        con.execute("""
            UPDATE store_sales
            SET ss_visit_segment = f.formula_val
            FROM _ss_visit_formula f
            WHERE store_sales.rowid = f._rowid
        """)
        con.execute("DROP TABLE _ss_visit_formula")
        # Step 2: remap sparse formula values to contiguous 1..N via random dense rank.
        con.execute("""
            UPDATE store_sales
            SET ss_visit_segment = mapping.new_level
            FROM (
                SELECT raw_val,
                       ROW_NUMBER() OVER (ORDER BY RANDOM()) AS new_level
                FROM (
                    SELECT DISTINCT ss_visit_segment AS raw_val
                    FROM store_sales
                ) t
            ) mapping
            WHERE store_sales.ss_visit_segment = mapping.raw_val
        """)
        count = con.execute(
            "SELECT COUNT(DISTINCT ss_visit_segment) FROM store_sales"
        ).fetchone()[0]
        print(f"  Done ({count} distinct ss_visit_segment categories).")
    if fd_mode == "T3A0":
        print(f"Applying T3A0: {FD_MODES['T3A0']}...")
        con.execute("ALTER TABLE store_sales DROP COLUMN ss_sold_date_sk")
        con.execute("ALTER TABLE store_sales ADD COLUMN ss_store_era_class VARCHAR DEFAULT ''")
        con.execute("""
            UPDATE store_sales
            SET ss_store_era_class = CASE
                WHEN s.s_market_id <= 3 AND d.d_year <= 1998 THEN 'Core Market — Pioneer'
                WHEN s.s_market_id <= 3 AND d.d_year >  1998 THEN 'Core Market — Expansion'
                WHEN s.s_market_id <= 7 AND d.d_year <= 1998 THEN 'Growth Market — Pioneer'
                WHEN s.s_market_id <= 7 AND d.d_year >  1998 THEN 'Growth Market — Expansion'
                ELSE 'Emerging Market'
            END
            FROM store s, date_dim d
            WHERE ss_store_sk = s.s_store_sk
              AND s.s_closed_date_sk = d.d_date_sk
        """)
        count = con.execute(
            "SELECT COUNT(DISTINCT ss_store_era_class) FROM store_sales WHERE ss_store_era_class <> ''"
        ).fetchone()[0]
        print(f"  Done (dropped ss_sold_date_sk; {count} distinct ss_store_era_class categories).")
    if fd_mode == "T2A1":
        print(f"Applying T2A1: {FD_MODES['T2A1']}...")
        con.execute("ALTER TABLE web_site ADD COLUMN web_launch_cohort VARCHAR DEFAULT ''")
        con.execute("""
            UPDATE web_site
            SET web_launch_cohort = CASE
                WHEN web_mkt_id <= 2 AND SUBSTRING(d.d_quarter_name, 5, 2) IN ('Q1','Q2')
                    THEN 'Primary Portal — Spring Cohort'
                WHEN web_mkt_id <= 2 AND SUBSTRING(d.d_quarter_name, 5, 2) IN ('Q3','Q4')
                    THEN 'Primary Portal — Fall Cohort'
                WHEN web_mkt_id <= 4 AND SUBSTRING(d.d_quarter_name, 5, 2) IN ('Q1','Q2')
                    THEN 'Regional — Spring Cohort'
                WHEN web_mkt_id <= 4 AND SUBSTRING(d.d_quarter_name, 5, 2) IN ('Q3','Q4')
                    THEN 'Regional — Fall Cohort'
                ELSE 'Emerging Cohort'
            END
            FROM date_dim d
            WHERE web_open_date_sk = d.d_date_sk
        """)
        count = con.execute(
            "SELECT COUNT(DISTINCT web_launch_cohort) FROM web_site WHERE web_launch_cohort <> ''"
        ).fetchone()[0]
        print(f"  Done ({count} distinct web_launch_cohort categories).")
    if fd_mode == "T4A0":
        print(f"Applying T4A0: {FD_MODES['T4A0']}...")
        con.execute("ALTER TABLE store_sales DROP COLUMN ss_hdemo_sk")
        con.execute("ALTER TABLE store_sales ADD COLUMN ss_customer_spend_tier VARCHAR DEFAULT ''")
        con.execute("""
            UPDATE store_sales
            SET ss_customer_spend_tier = CASE
                WHEN c.c_preferred_cust_flag = 'Y'
                     AND hd.hd_buy_potential IN ('>10000','5001-10000')
                     AND ib.ib_lower_bound > 70000  THEN 'Premium VIP'
                WHEN c.c_preferred_cust_flag = 'Y'
                     AND ib.ib_lower_bound >= 30000  THEN 'Loyal Mid-to-High'
                WHEN c.c_preferred_cust_flag = 'N'
                     AND ib.ib_lower_bound > 70000   THEN 'High-Income Occasional'
                WHEN ib.ib_lower_bound < 30000        THEN 'Budget'
                ELSE 'Standard'
            END
            FROM customer c, household_demographics hd, income_band ib
            WHERE ss_customer_sk = c.c_customer_sk
              AND c.c_current_hdemo_sk = hd.hd_demo_sk
              AND hd.hd_income_band_sk = ib.ib_income_band_sk
        """)
        count = con.execute(
            "SELECT COUNT(DISTINCT ss_customer_spend_tier) FROM store_sales WHERE ss_customer_spend_tier <> ''"
        ).fetchone()[0]
        print(f"  Done (dropped ss_hdemo_sk; {count} distinct ss_customer_spend_tier categories).")
    if fd_mode == "T3A1":
        print(f"Applying T3A1: {FD_MODES['T3A1']}...")
        con.execute("ALTER TABLE web_page ADD COLUMN wp_audience_segment VARCHAR DEFAULT ''")
        con.execute("""
            UPDATE web_page
            SET wp_audience_segment = CASE
                WHEN wp_char_count > 5000
                     AND c.c_birth_year >= 1980
                     AND ca.ca_location_type = 'apartment'  THEN 'Digital Native Urban'
                WHEN wp_char_count > 5000
                     AND c.c_birth_year < 1980              THEN 'Engaged Established'
                WHEN wp_char_count < 2000
                     AND c.c_birth_year >= 1980             THEN 'Mobile Young'
                WHEN wp_char_count BETWEEN 2000 AND 5000    THEN 'Mainstream'
                ELSE 'General'
            END
            FROM customer c, customer_address ca
            WHERE wp_customer_sk = c.c_customer_sk
              AND c.c_current_addr_sk = ca.ca_address_sk
        """)
        count = con.execute(
            "SELECT COUNT(DISTINCT wp_audience_segment) FROM web_page WHERE wp_audience_segment <> ''"
        ).fetchone()[0]
        print(f"  Done ({count} distinct wp_audience_segment categories).")
    if fd_mode == "T5A0":
        print(f"Applying T5A0: {FD_MODES['T5A0']}...")
        con.execute("ALTER TABLE web_sales DROP COLUMN ws_bill_customer_sk")
        con.execute("ALTER TABLE web_sales DROP COLUMN ws_bill_hdemo_sk")
        con.execute("ALTER TABLE web_sales ADD COLUMN ws_offer_eligibility VARCHAR DEFAULT ''")
        con.execute("""
            UPDATE web_sales
            SET ws_offer_eligibility = CASE
                WHEN wp.wp_type IN ('ad','order')
                     AND c.c_preferred_cust_flag = 'Y'
                     AND ib.ib_upper_bound > 70000   THEN 'VIP Premium Offer'
                WHEN wp.wp_type IN ('ad','order')
                     AND c.c_preferred_cust_flag = 'Y' THEN 'VIP Standard Offer'
                WHEN wp.wp_type = 'general'
                     AND hd.hd_vehicle_count >= 2
                     AND ib.ib_upper_bound > 70000   THEN 'Auto-Segment High'
                WHEN c.c_preferred_cust_flag = 'N'
                     AND ib.ib_upper_bound <= 30000  THEN 'Budget Targeting'
                ELSE 'General Offer'
            END
            FROM web_page wp, customer c, household_demographics hd, income_band ib
            WHERE ws_web_page_sk = wp.wp_web_page_sk
              AND wp.wp_customer_sk = c.c_customer_sk
              AND c.c_current_hdemo_sk = hd.hd_demo_sk
              AND hd.hd_income_band_sk = ib.ib_income_band_sk
        """)
        # set '' as "General Offer" to avoid empty category
        con.execute("""
            UPDATE web_sales
            SET ws_offer_eligibility = 'General Offer'
            WHERE ws_offer_eligibility = ''
        """)
        count = con.execute(
            "SELECT COUNT(DISTINCT ws_offer_eligibility) FROM web_sales WHERE ws_offer_eligibility <> ''"
        ).fetchone()[0]
        print(f"  Done (dropped ws_bill_customer_sk, ws_bill_hdemo_sk; {count} distinct ws_offer_eligibility categories).")
    if fd_mode == "T4A1":
        print(f"Applying T4A1: {FD_MODES['T4A1']}...")
        con.execute("ALTER TABLE web_page ADD COLUMN wp_content_value_tier VARCHAR DEFAULT ''")
        con.execute("""
            UPDATE web_page
            SET wp_content_value_tier = CASE
                WHEN wp_char_count > 5000
                     AND ib.ib_lower_bound >= 70000
                     AND hd.hd_dep_count = 0        THEN 'Premium Childless Affluent'
                WHEN wp_char_count > 5000
                     AND hd.hd_dep_count >= 2        THEN 'Rich Content Family'
                WHEN wp_char_count < 2000
                     AND c.c_birth_year >= 1980      THEN 'Snackable Youth'
                WHEN ib.ib_lower_bound < 30000        THEN 'Value Reach'
                ELSE 'Broad Audience'
            END
            FROM customer c, household_demographics hd, income_band ib
            WHERE wp_customer_sk = c.c_customer_sk
              AND c.c_current_hdemo_sk = hd.hd_demo_sk
              AND hd.hd_income_band_sk = ib.ib_income_band_sk
        """)
        count = con.execute(
            "SELECT COUNT(DISTINCT wp_content_value_tier) FROM web_page WHERE wp_content_value_tier <> ''"
        ).fetchone()[0]
        print(f"  Done ({count} distinct wp_content_value_tier categories).")
    if fd_mode == "T4A1b":
        print(f"Applying T4A1b: {FD_MODES['T4A1b']}...")
        con.execute("ALTER TABLE store_sales DROP COLUMN ss_hdemo_sk")
        con.execute("ALTER TABLE store_sales ADD COLUMN ss_service_tier VARCHAR DEFAULT ''")
        con.execute("""
            UPDATE store_sales
            SET ss_service_tier = CASE
                WHEN ss_quantity > 50  AND ib.ib_upper_bound > 120000 THEN 'Bulk Premium'
                WHEN ss_quantity > 50  AND ib.ib_upper_bound > 50000  THEN 'Bulk Mid'
                WHEN ss_quantity > 50                                   THEN 'Bulk Budget'
                WHEN ss_quantity > 10  AND ib.ib_upper_bound > 120000 THEN 'Regular Premium'
                WHEN ss_quantity > 10  AND ib.ib_upper_bound > 50000  THEN 'Regular Mid'
                WHEN ss_quantity > 10                                   THEN 'Regular Budget'
                WHEN                      ib.ib_upper_bound > 120000  THEN 'Small Premium'
                WHEN                      ib.ib_upper_bound > 50000   THEN 'Small Mid'
                ELSE 'Small Budget'
            END
            FROM customer c, household_demographics hd, income_band ib
            WHERE ss_customer_sk = c.c_customer_sk
              AND c.c_current_hdemo_sk = hd.hd_demo_sk
              AND hd.hd_income_band_sk = ib.ib_income_band_sk
        """)
        # set all '' to "Small Budget" to avoid empty category
        con.execute("""
            UPDATE store_sales
            SET ss_service_tier = 'Small Budget'
            WHERE ss_service_tier = ''
        """)
        count = con.execute(
            "SELECT COUNT(DISTINCT ss_service_tier) FROM store_sales WHERE ss_service_tier <> ''"
        ).fetchone()[0]
        print(f"  Done (dropped ss_hdemo_sk; {count} distinct ss_service_tier categories).")


def generate_tpcds_database(
    scale_factor: float,
    db_path: str,
    sql_dir: Path,
    ad_mode: str | None,
    fd_mode: str | None,
    store_queries: bool,
) -> None:
    if os.path.exists(db_path):
        print(
            f"Error: Database file '{db_path}' already exists. "
            "Please remove it first or choose a different path.",
            file=sys.stderr,
        )
        sys.exit(1)

    clean_db_path = f"sf{scale_factor}/{CLEAN_DB_FILENAME}"
    if ad_mode is not None:
        mode_desc = f"ad_mode: {ad_mode}"
    elif fd_mode is not None:
        mode_desc = f"fd_mode: {fd_mode}"
    else:
        mode_desc = "clean"
    print(f"Creating TPC-DS database at '{db_path}' (scale factor: {scale_factor}, {mode_desc})")

    ensure_clean_db(scale_factor, clean_db_path)

    print(f"Copying base database to '{db_path}'...")
    parent = os.path.dirname(db_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    shutil.copy2(clean_db_path, db_path)

    con = duckdb.connect(db_path)

    if ad_mode is not None:
        con.execute("INSTALL tpcds")
        con.execute("LOAD tpcds")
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
            "Use --ad_mode to materialize all 99 query results and apply an anomaly; "
            "use --fd_mode to apply a functional-dependency column; "
            "omit both for a clean database with only the 24 base tables. "
            "A shared clean base database is created once and reused across modes."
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
        help="Directory to write per-query .sql files (requires --ad_mode and --store_queries)",
    )
    parser.add_argument(
        "--ad_mode",
        default=None,
        choices=sorted(AD_MODES),
        help="Anomaly-detection mode. Options: " + "; ".join(f"{k}: {v}" for k, v in sorted(AD_MODES.items())),
    )
    parser.add_argument(
        "--fd_mode",
        default=None,
        choices=sorted(FD_MODES),
        help="Functional-dependency mode (no materialized views). Options: " + "; ".join(f"{k}: {v}" for k, v in sorted(FD_MODES.items())),
    )
    parser.add_argument(
        "--store_queries",
        action="store_true",
        default=False,
        help="Write per-query .sql files to --sql_dir (only valid with --ad_mode)",
    )
    args = parser.parse_args()

    if args.ad_mode is not None and args.fd_mode is not None:
        print("Error: --ad_mode and --fd_mode are mutually exclusive.", file=sys.stderr)
        sys.exit(1)

    if args.store_queries and args.ad_mode is None:
        print("Error: --store_queries requires --ad_mode.", file=sys.stderr)
        sys.exit(1)

    if args.scale_factor <= 0:
        print("Error: scale_factor must be a positive number.", file=sys.stderr)
        sys.exit(1)

    mode_name = args.ad_mode or args.fd_mode or "clean"
    db_path = args.db_path or f"sf{args.scale_factor}/tpcds_{mode_name}.duckdb"
    sql_dir = args.sql_dir or f"sf{args.scale_factor}/queries"
    generate_tpcds_database(
        args.scale_factor, db_path, Path(sql_dir),
        ad_mode=args.ad_mode, fd_mode=args.fd_mode,
        store_queries=args.store_queries,
    )


if __name__ == "__main__":
    main()
