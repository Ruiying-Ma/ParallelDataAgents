import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)

candidates = [
    "ss.ss_quantity",
    "ss.ss_wholesale_cost",
    "ss.ss_list_price",
    "ss.ss_sales_price",
    "ss.ss_ext_discount_amt",
    "ss.ss_ext_sales_price",
    "ss.ss_ext_wholesale_cost",
    "ss.ss_ext_list_price",
    "ss.ss_ext_tax",
    "ss.ss_coupon_amt",
    "ss.ss_net_paid",
    "ss.ss_net_paid_inc_tax",
    "ss.ss_net_profit",
    "d.d_year",
    "d.d_dow",
    "d.d_moy",
    "d.d_dom",
    "d.d_qoy",
    "d.d_fy_year",
    "d.d_day_name",
    "d.d_quarter_name",
    "d.d_holiday",
    "d.d_weekend",
    "d.d_following_holiday",
    "t.t_hour",
    "t.t_minute",
    "t.t_second",
    "t.t_am_pm",
    "t.t_shift",
    "t.t_sub_shift",
    "t.t_meal_time",
    "cd.cd_gender",
    "cd.cd_marital_status",
    "cd.cd_education_status",
    "cd.cd_purchase_estimate",
    "cd.cd_credit_rating",
    "cd.cd_dep_count",
    "cd.cd_dep_employed_count",
    "cd.cd_dep_college_count",
    "hd.hd_buy_potential",
    "hd.hd_dep_count",
    "hd.hd_vehicle_count",
    "ib.ib_lower_bound",
    "ib.ib_upper_bound",
    "ca.ca_city",
    "ca.ca_county",
    "ca.ca_state",
    "ca.ca_zip",
    "ca.ca_country",
    "ca.ca_gmt_offset",
    "ca.ca_location_type",
    "i.i_rec_start_date",
    "i.i_rec_end_date",
    "i.i_item_desc",
    "i.i_current_price",
    "i.i_wholesale_cost",
    "i.i_brand",
    "i.i_class",
    "i.i_category",
    "i.i_manufact",
    "i.i_size",
    "i.i_formulation",
    "i.i_color",
    "i.i_units",
    "i.i_container",
    "i.i_product_name",
    "s.s_rec_start_date",
    "s.s_rec_end_date",
    "s.s_store_name",
    "s.s_number_employees",
    "s.s_floor_space",
    "s.s_hours",
    "s.s_manager",
    "s.s_geography_class",
    "s.s_market_desc",
    "s.s_market_manager",
    "s.s_division_name",
    "s.s_company_name",
    "s.s_city",
    "s.s_county",
    "s.s_state",
    "s.s_zip",
    "s.s_country",
    "s.s_gmt_offset",
    "s.s_tax_percentage",
    "p.p_cost",
    "p.p_response_target",
    "p.p_promo_name",
    "p.p_channel_dmail",
    "p.p_channel_email",
    "p.p_channel_catalog",
    "p.p_channel_tv",
    "p.p_channel_radio",
    "p.p_channel_press",
    "p.p_channel_event",
    "p.p_channel_demo",
    "p.p_channel_details",
    "p.p_purpose",
    "p.p_discount_active",
    "c.c_salutation",
    "c.c_preferred_cust_flag",
    "c.c_birth_day",
    "c.c_birth_month",
    "c.c_birth_year",
    "c.c_birth_country",
]

template = """
WITH grouped AS (
    SELECT {candidate} AS determinant,
           COUNT(DISTINCT ss.ss_visit_segment) AS target_count
    FROM store_sales ss
    LEFT JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = ss.ss_sold_time_sk
    LEFT JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
    LEFT JOIN item i ON i.i_item_sk = ss.ss_item_sk
    LEFT JOIN store s ON s.s_store_sk = ss.ss_store_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
    LEFT JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
    GROUP BY {candidate}
)
SELECT COUNT(*) FILTER (WHERE target_count > 1) AS violating_groups,
       MAX(target_count) AS max_target_count,
       COUNT(*) AS determinant_groups
FROM grouped
"""

con.loop(
    template,
    candidate=candidates,
    top_k=0.10,
    order_by=[
        ("violating_groups", "asc"),
        ("max_target_count", "asc"),
        ("determinant_groups", "asc"),
    ],
)
