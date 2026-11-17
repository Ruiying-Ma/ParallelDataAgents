import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=4)

prefix = r"""
WITH base AS MATERIALIZED (
    SELECT i.i_manufact_id AS manufact_id, d.d_year AS syear,
           ss.ss_wholesale_cost AS cost,
           i.i_brand, i.i_class, i.i_category, i.i_size, i.i_color, i.i_units,
           i.i_container, i.i_manager_id,
           c.c_preferred_cust_flag, c.c_birth_month, c.c_birth_country,
           CAST(FLOOR(c.c_birth_year / 10) * 10 AS INTEGER) AS birth_decade,
           cd.cd_gender, cd.cd_marital_status, cd.cd_education_status,
           cd.cd_purchase_estimate, cd.cd_credit_rating, cd.cd_dep_count,
           cd.cd_dep_employed_count, cd.cd_dep_college_count,
           hd.hd_income_band_sk, hd.hd_buy_potential, hd.hd_dep_count,
           hd.hd_vehicle_count,
           ca.ca_city, ca.ca_county, ca.ca_state, ca.ca_gmt_offset,
           ca.ca_location_type,
           s.s_store_name, s.s_number_employees, s.s_floor_space, s.s_hours,
           s.s_market_id, s.s_geography_class, s.s_market_manager,
           s.s_division_id, s.s_division_name, s.s_company_id, s.s_company_name,
           s.s_city, s.s_county, s.s_state, s.s_gmt_offset, s.s_tax_percentage,
           p.p_channel_dmail, p.p_channel_email, p.p_channel_catalog,
           p.p_channel_tv, p.p_channel_radio, p.p_channel_press,
           p.p_channel_event, p.p_channel_demo, p.p_purpose,
           p.p_discount_active,
           d.d_moy, d.d_qoy, d.d_dow, d.d_day_name, d.d_holiday,
           d.d_weekend, d.d_following_holiday,
           t.t_hour, t.t_am_pm, t.t_shift, t.t_sub_shift, t.t_meal_time
    FROM store_sales ss
    JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
    JOIN customer c ON ss.ss_customer_sk = c.c_customer_sk
    JOIN item i ON ss.ss_item_sk = i.i_item_sk
    LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk = cd.cd_demo_sk
    LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk = hd.hd_demo_sk
    LEFT JOIN customer_address ca ON ss.ss_addr_sk = ca.ca_address_sk
    LEFT JOIN store s ON ss.ss_store_sk = s.s_store_sk
    LEFT JOIN promotion p ON ss.ss_promo_sk = p.p_promo_sk
    LEFT JOIN time_dim t ON ss.ss_sold_time_sk = t.t_time_sk
)
"""

template = r"""
WITH g AS MATERIALIZED (
    SELECT {attr} AS val, manufact_id, syear, COUNT(*) AS cnt, SUM(cost) AS s1
    FROM base GROUP BY val, manufact_id, syear
),
vals AS MATERIALIZED (
    SELECT val FROM g WHERE val IS NOT NULL
    GROUP BY val HAVING SUM(cnt) >= 30
),
t AS MATERIALIZED (
    SELECT y1.val, y1.syear AS year1,
           SUM(y2.s1) / SUM(y2.cnt) - SUM(y1.s1) / SUM(y1.cnt) AS delta,
           SUM(y1.cnt) + SUM(y2.cnt) AS pair_rows,
           COUNT(DISTINCT y1.manufact_id) AS manufacturers
    FROM g y1 JOIN g y2
      ON y1.val IS NOT DISTINCT FROM y2.val
     AND y1.manufact_id = y2.manufact_id
     AND y2.syear = y1.syear + 1
    JOIN vals v ON y1.val IS NOT DISTINCT FROM v.val
    GROUP BY y1.val, y1.syear
),
scores AS (
    SELECT val,
           MAX(delta) FILTER (WHERE year1 = 2001) AS target_delta,
           AVG(delta) FILTER (WHERE year1 <> 2001) AS baseline_delta,
           MAX(pair_rows) FILTER (WHERE year1 = 2001) AS target_rows,
           MAX(manufacturers) FILTER (WHERE year1 = 2001) AS target_manufacturers
    FROM t GROUP BY val
)
SELECT CAST(val AS VARCHAR) AS subgroup_value,
       target_delta, baseline_delta,
       target_delta - baseline_delta AS anomaly,
       target_rows, target_manufacturers
FROM scores
WHERE target_delta IS NOT NULL AND baseline_delta IS NOT NULL
ORDER BY anomaly DESC
LIMIT 1
"""

attrs = [
    "i_brand", "i_class", "i_category", "i_size", "i_color", "i_units",
    "i_container", "i_manager_id", "c_preferred_cust_flag", "c_birth_month",
    "c_birth_country", "birth_decade", "cd_gender", "cd_marital_status",
    "cd_education_status", "cd_purchase_estimate", "cd_credit_rating",
    "cd_dep_count", "cd_dep_employed_count", "cd_dep_college_count",
    "hd_income_band_sk", "hd_buy_potential", "hd_dep_count", "hd_vehicle_count",
    "ca_city", "ca_county", "ca_state", "ca_gmt_offset", "ca_location_type",
    "s_store_name", "s_number_employees", "s_floor_space", "s_hours",
    "s_market_id", "s_geography_class", "s_market_manager", "s_division_id",
    "s_division_name", "s_company_id", "s_company_name", "s_city", "s_county",
    "s_state", "s_gmt_offset", "s_tax_percentage", "p_channel_dmail",
    "p_channel_email", "p_channel_catalog", "p_channel_tv", "p_channel_radio",
    "p_channel_press", "p_channel_event", "p_channel_demo", "p_purpose",
    "p_discount_active", "d_moy", "d_qoy", "d_dow", "d_day_name",
    "d_holiday", "d_weekend", "d_following_holiday", "t_hour", "t_am_pm",
    "t_shift", "t_sub_shift", "t_meal_time",
]

con.loop(
    template,
    prefix=prefix,
    attr=attrs,
    top_k=0.08,
    order_by=[("anomaly", "desc")],
)
