import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)

columns = [
    "ss_quantity",
    "ss_wholesale_cost",
    "ss_list_price",
    "ss_sales_price",
    "ss_ext_discount_amt",
    "ss_ext_sales_price",
    "ss_ext_wholesale_cost",
    "ss_ext_list_price",
    "ss_ext_tax",
    "ss_coupon_amt",
    "ss_net_paid",
    "ss_net_paid_inc_tax",
    "ss_net_profit",
    "d_date",
    "d_month_seq",
    "d_week_seq",
    "d_quarter_seq",
    "d_year",
    "d_dow",
    "d_moy",
    "d_dom",
    "d_qoy",
    "d_fy_year",
    "d_fy_quarter_seq",
    "d_fy_week_seq",
    "d_day_name",
    "d_quarter_name",
    "d_holiday",
    "d_weekend",
    "d_following_holiday",
    "t_time",
    "t_hour",
    "t_minute",
    "t_second",
    "t_am_pm",
    "t_shift",
    "t_sub_shift",
    "t_meal_time",
    "cd_gender",
    "cd_marital_status",
    "cd_education_status",
    "cd_purchase_estimate",
    "cd_credit_rating",
    "cd_dep_count",
    "cd_dep_employed_count",
    "cd_dep_college_count",
    "hd_buy_potential",
    "hd_dep_count",
    "hd_vehicle_count",
    "ib_lower_bound",
    "ib_upper_bound",
    "ca_street_number",
    "ca_street_name",
    "ca_street_type",
    "ca_suite_number",
    "ca_city",
    "ca_county",
    "ca_state",
    "ca_zip",
    "ca_country",
    "ca_gmt_offset",
    "ca_location_type",
    "s_store_name",
    "s_number_employees",
    "s_floor_space",
    "s_hours",
    "s_manager",
    "s_market_id",
    "s_geography_class",
    "s_market_desc",
    "s_market_manager",
    "s_division_id",
    "s_division_name",
    "s_company_id",
    "s_company_name",
    "s_city",
    "s_county",
    "s_state",
    "s_zip",
    "s_country",
    "s_gmt_offset",
    "s_tax_percentage",
    "i_item_desc",
    "i_current_price",
    "i_wholesale_cost",
    "i_brand",
    "i_class",
    "i_category",
    "i_manufact",
    "i_size",
    "i_formulation",
    "i_color",
    "i_units",
    "i_container",
    "i_manager_id",
    "i_product_name",
    "p_cost",
    "p_response_target",
    "p_promo_name",
    "p_channel_dmail",
    "p_channel_email",
    "p_channel_catalog",
    "p_channel_tv",
    "p_channel_radio",
    "p_channel_press",
    "p_channel_event",
    "p_channel_demo",
    "p_channel_details",
    "p_purpose",
    "p_discount_active",
    "c_salutation",
    "c_preferred_cust_flag",
    "c_birth_day",
    "c_birth_month",
    "c_birth_year",
    "c_birth_country",
]

prefix = """
WITH base AS (
    SELECT ss.ss_visit_segment,
           ss.ss_quantity, ss.ss_wholesale_cost, ss.ss_list_price, ss.ss_sales_price,
           ss.ss_ext_discount_amt, ss.ss_ext_sales_price, ss.ss_ext_wholesale_cost,
           ss.ss_ext_list_price, ss.ss_ext_tax, ss.ss_coupon_amt, ss.ss_net_paid,
           ss.ss_net_paid_inc_tax, ss.ss_net_profit,
           d.*, t.*, cd.*, hd.*, ib.*, ca.*, s.*, i.*, p.*, c.*
    FROM store_sales ss
    LEFT JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = ss.ss_sold_time_sk
    LEFT JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
    LEFT JOIN store s ON s.s_store_sk = ss.ss_store_sk
    LEFT JOIN item i ON i.i_item_sk = ss.ss_item_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
    LEFT JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
)
"""

con.loop(
    """
    SELECT COUNT(*) AS violating_groups,
           COALESCE(MAX(target_count), 0) AS max_targets_per_value
    FROM (
        SELECT {col}, COUNT(DISTINCT ss_visit_segment) AS target_count
        FROM base
        GROUP BY {col}
        HAVING COUNT(DISTINCT ss_visit_segment) > 1
    ) v
    """,
    prefix=prefix,
    col=columns,
    top_k=0.08,
    order_by=[("violating_groups", "asc"), ("max_targets_per_value", "asc")],
)
