import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)

candidates = [
    "ss_quantity", "ss_wholesale_cost", "ss_list_price", "ss_sales_price",
    "ss_ext_discount_amt", "ss_ext_sales_price", "ss_ext_wholesale_cost",
    "ss_ext_list_price", "ss_ext_tax", "ss_coupon_amt", "ss_net_paid",
    "ss_net_paid_inc_tax", "ss_net_profit",
    "d_year", "d_moy", "d_dow", "d_dom", "d_day_name", "d_quarter_name",
    "d_holiday", "d_weekend", "d_following_holiday",
    "t_hour", "t_minute", "t_second", "t_am_pm", "t_shift", "t_sub_shift",
    "t_meal_time",
    "cd_gender", "cd_marital_status", "cd_education_status",
    "cd_purchase_estimate", "cd_credit_rating", "cd_dep_count",
    "cd_dep_employed_count", "cd_dep_college_count",
    "hd_buy_potential", "hd_dep_count", "hd_vehicle_count",
    "ib_lower_bound", "ib_upper_bound",
    "ca_city", "ca_county", "ca_state", "ca_country", "ca_gmt_offset",
    "ca_location_type",
    "i_current_price", "i_wholesale_cost", "i_brand", "i_class", "i_category",
    "i_manufact", "i_size", "i_formulation", "i_color", "i_units",
    "i_container",
    "s_number_employees", "s_floor_space", "s_hours", "s_geography_class",
    "s_market_desc", "s_division_name", "s_company_name", "s_city", "s_county",
    "s_state", "s_country", "s_gmt_offset", "s_tax_percentage",
    "p_cost", "p_response_target", "p_channel_dmail", "p_channel_email",
    "p_channel_catalog", "p_channel_tv", "p_channel_radio", "p_channel_press",
    "p_channel_event", "p_channel_demo", "p_purpose", "p_discount_active",
    "c_preferred_cust_flag", "c_birth_day", "c_birth_month", "c_birth_year",
    "c_birth_country",
]

prefix = """
WITH data AS MATERIALIZED (
  SELECT
    ss.*,
    d.d_year, d.d_moy, d.d_dow, d.d_dom, d.d_day_name, d.d_quarter_name,
    d.d_holiday, d.d_weekend, d.d_following_holiday,
    t.t_hour, t.t_minute, t.t_second, t.t_am_pm, t.t_shift, t.t_sub_shift,
    t.t_meal_time,
    cd.cd_gender, cd.cd_marital_status, cd.cd_education_status,
    cd.cd_purchase_estimate, cd.cd_credit_rating, cd.cd_dep_count,
    cd.cd_dep_employed_count, cd.cd_dep_college_count,
    hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
    ib.ib_lower_bound, ib.ib_upper_bound,
    ca.ca_city, ca.ca_county, ca.ca_state, ca.ca_country, ca.ca_gmt_offset,
    ca.ca_location_type,
    i.i_current_price, i.i_wholesale_cost, i.i_brand, i.i_class, i.i_category,
    i.i_manufact, i.i_size, i.i_formulation, i.i_color, i.i_units, i.i_container,
    s.s_number_employees, s.s_floor_space, s.s_hours, s.s_geography_class,
    s.s_market_desc, s.s_division_name, s.s_company_name, s.s_city, s.s_county,
    s.s_state, s.s_country, s.s_gmt_offset, s.s_tax_percentage,
    p.p_cost, p.p_response_target, p.p_channel_dmail, p.p_channel_email,
    p.p_channel_catalog, p.p_channel_tv, p.p_channel_radio, p.p_channel_press,
    p.p_channel_event, p.p_channel_demo, p.p_purpose, p.p_discount_active,
    c.c_preferred_cust_flag, c.c_birth_day, c.c_birth_month, c.c_birth_year,
    c.c_birth_country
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
)
"""

template = """
SELECT
  COUNT(DISTINCT {candidate}) AS determinant_values,
  COUNT(*) AS target_determinant_pairs,
  COUNT(*) - COUNT(DISTINCT ss_visit_segment) AS target_mapping_excess,
  SUM(CASE WHEN target_rows > 1 THEN 1 ELSE 0 END) AS violating_groups,
  MAX(target_rows) AS max_targets_per_group
FROM (
  SELECT {candidate}, ss_visit_segment, COUNT(*) AS rows_in_mapping,
         COUNT(*) OVER (PARTITION BY {candidate}) AS target_rows
  FROM data
  GROUP BY {candidate}, ss_visit_segment
) mappings
"""

con.loop(
    template,
    prefix=prefix,
    candidate=candidates,
    top_k=0.20,
    order_by=[("target_mapping_excess", "asc"), ("max_targets_per_group", "asc")],
)
