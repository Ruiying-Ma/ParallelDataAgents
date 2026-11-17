import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)

candidates = [
    "ss_quantity", "ss_wholesale_cost", "ss_list_price", "ss_sales_price",
    "ss_ext_discount_amt", "ss_ext_sales_price", "ss_ext_wholesale_cost",
    "ss_ext_list_price", "ss_ext_tax", "ss_coupon_amt", "ss_net_paid",
    "ss_net_paid_inc_tax", "ss_net_profit",
    "d_year", "d_dow", "d_moy", "d_dom", "d_qoy", "d_day_name",
    "d_quarter_name", "d_holiday", "d_weekend", "d_following_holiday",
    "t_hour", "t_minute", "t_second", "t_am_pm", "t_shift", "t_sub_shift", "t_meal_time",
    "i_current_price", "i_wholesale_cost", "i_brand", "i_class", "i_category",
    "i_manufact", "i_size", "i_formulation", "i_color", "i_units", "i_container",
    "i_product_name",
    "cd_gender", "cd_marital_status", "cd_education_status", "cd_purchase_estimate",
    "cd_credit_rating", "cd_dep_count", "cd_dep_employed_count", "cd_dep_college_count",
    "hd_buy_potential", "hd_dep_count", "hd_vehicle_count", "ib_lower_bound", "ib_upper_bound",
    "ca_city", "ca_county", "ca_state", "ca_zip", "ca_country", "ca_gmt_offset", "ca_location_type",
    "s_store_name", "s_number_employees", "s_floor_space", "s_hours", "s_manager",
    "s_geography_class", "s_market_desc", "s_market_manager", "s_division_name",
    "s_company_name", "s_city", "s_county", "s_state", "s_zip", "s_country",
    "s_gmt_offset", "s_tax_percentage",
    "p_cost", "p_response_target", "p_promo_name", "p_channel_dmail", "p_channel_email",
    "p_channel_catalog", "p_channel_tv", "p_channel_radio", "p_channel_press",
    "p_channel_event", "p_channel_demo", "p_channel_details", "p_purpose", "p_discount_active",
    "c_salutation", "c_preferred_cust_flag", "c_birth_day", "c_birth_month", "c_birth_year",
    "c_birth_country"
]

prefix = """
WITH joined AS MATERIALIZED (
    SELECT ss.*,
           d.d_year, d.d_dow, d.d_moy, d.d_dom, d.d_qoy, d.d_day_name,
           d.d_quarter_name, d.d_holiday, d.d_weekend, d.d_following_holiday,
           t.t_hour, t.t_minute, t.t_second, t.t_am_pm, t.t_shift, t.t_sub_shift, t.t_meal_time,
           i.i_current_price, i.i_wholesale_cost, i.i_brand, i.i_class, i.i_category,
           i.i_manufact, i.i_size, i.i_formulation, i.i_color, i.i_units, i.i_container,
           i.i_product_name,
           cd.cd_gender, cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate,
           cd.cd_credit_rating, cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
           hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
           ib.ib_lower_bound, ib.ib_upper_bound,
           ca.ca_city, ca.ca_county, ca.ca_state, ca.ca_zip, ca.ca_country,
           ca.ca_gmt_offset, ca.ca_location_type,
           s.s_store_name, s.s_number_employees, s.s_floor_space, s.s_hours, s.s_manager,
           s.s_geography_class, s.s_market_desc, s.s_market_manager, s.s_division_name,
           s.s_company_name, s.s_city, s.s_county, s.s_state, s.s_zip, s.s_country,
           s.s_gmt_offset, s.s_tax_percentage,
           p.p_cost, p.p_response_target, p.p_promo_name, p.p_channel_dmail, p.p_channel_email,
           p.p_channel_catalog, p.p_channel_tv, p.p_channel_radio, p.p_channel_press,
           p.p_channel_event, p.p_channel_demo, p.p_channel_details, p.p_purpose, p.p_discount_active,
           c.c_salutation, c.c_preferred_cust_flag, c.c_birth_day, c.c_birth_month,
           c.c_birth_year, c.c_birth_country
    FROM store_sales ss
    LEFT JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
    LEFT JOIN time_dim t ON ss.ss_sold_time_sk = t.t_time_sk
    LEFT JOIN item i ON ss.ss_item_sk = i.i_item_sk
    LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk = cd.cd_demo_sk
    LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk = hd.hd_demo_sk
    LEFT JOIN income_band ib ON hd.hd_income_band_sk = ib.ib_income_band_sk
    LEFT JOIN customer_address ca ON ss.ss_addr_sk = ca.ca_address_sk
    LEFT JOIN store s ON ss.ss_store_sk = s.s_store_sk
    LEFT JOIN promotion p ON ss.ss_promo_sk = p.p_promo_sk
    LEFT JOIN customer c ON ss.ss_customer_sk = c.c_customer_sk
)
"""

template = """
SELECT
    COUNT(*) FILTER (WHERE target_count > 1) AS violating_groups,
    MAX(target_count) AS max_targets_per_value,
    COUNT(*) AS determinant_groups,
    COUNT(*) FILTER (WHERE row_count > 1) AS repeated_groups,
    MAX(row_count) AS max_rows_per_value
FROM (
    SELECT {candidate_a}, {candidate_b},
           COUNT(DISTINCT ss_visit_segment) AS target_count,
           COUNT(*) AS row_count
    FROM joined
    GROUP BY {candidate_a}, {candidate_b}
) grouped
"""

con.loop(
    template,
    prefix=prefix,
    candidate_a=candidates,
    candidate_b=candidates,
    where=lambda candidate_a, candidate_b: candidate_a != candidate_b,
    distinct=True,
    top_k=0.003,
    order_by=[("violating_groups", "asc"), ("repeated_groups", "desc")],
)
