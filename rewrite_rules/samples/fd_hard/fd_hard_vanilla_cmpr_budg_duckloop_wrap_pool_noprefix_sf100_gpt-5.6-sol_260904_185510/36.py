import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)

candidates = [
    "ss.ss_quantity",
    "c.c_salutation",
    "c.c_preferred_cust_flag",
    "c.c_birth_day",
    "c.c_birth_month",
    "c.c_birth_year",
    "c.c_birth_country",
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
    "d.d_year",
    "d.d_dow",
    "d.d_moy",
    "d.d_dom",
    "d.d_qoy",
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
    "s.s_number_employees",
    "s.s_floor_space",
    "s.s_hours",
    "s.s_geography_class",
    "s.s_market_desc",
    "s.s_division_name",
    "s.s_company_name",
    "s.s_city",
    "s.s_county",
    "s.s_state",
    "s.s_zip",
    "s.s_gmt_offset",
    "s.s_tax_percentage",
    "p.p_cost",
    "p.p_response_target",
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
]

con.loop(
    """
    SELECT
        COUNT(*) FILTER (WHERE value_count > 1) AS violating_segments,
        MAX(value_count) AS max_values_per_segment,
        COUNT(DISTINCT candidate_value) AS candidate_cardinality
    FROM (
        SELECT ss.ss_visit_segment, {candidate} AS candidate_value,
               COUNT(DISTINCT {candidate}) AS value_count
        FROM store_sales ss
        LEFT JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
        LEFT JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
        LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
        LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
        LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
        LEFT JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
        LEFT JOIN time_dim t ON t.t_time_sk = ss.ss_sold_time_sk
        LEFT JOIN item i ON i.i_item_sk = ss.ss_item_sk
        LEFT JOIN store s ON s.s_store_sk = ss.ss_store_sk
        LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
        WHERE {candidate} IS NOT NULL
        GROUP BY ss.ss_visit_segment, {candidate}
    ) component_values
    """,
    candidate=candidates,
    top_k=0.15,
    order_by=[("violating_segments", "asc"), ("candidate_cardinality", "asc")],
)
