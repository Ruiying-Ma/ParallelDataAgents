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
           ccd.cd_gender AS cur_gender,
           ccd.cd_marital_status AS cur_marital_status,
           ccd.cd_education_status AS cur_education_status,
           ccd.cd_purchase_estimate AS cur_purchase_estimate,
           ccd.cd_credit_rating AS cur_credit_rating,
           ccd.cd_dep_count AS cur_dep_count,
           ccd.cd_dep_employed_count AS cur_dep_employed_count,
           ccd.cd_dep_college_count AS cur_dep_college_count,
           chd.hd_income_band_sk AS cur_income_band_sk,
           chd.hd_buy_potential AS cur_buy_potential,
           chd.hd_dep_count AS cur_hd_dep_count,
           chd.hd_vehicle_count AS cur_vehicle_count,
           ib.ib_lower_bound, ib.ib_upper_bound,
           cca.ca_city AS cur_city, cca.ca_county AS cur_county,
           cca.ca_state AS cur_state, cca.ca_gmt_offset AS cur_gmt_offset,
           cca.ca_location_type AS cur_location_type,
           s.s_store_name, s.s_number_employees, s.s_floor_space, s.s_hours,
           s.s_market_id, s.s_geography_class, s.s_market_manager,
           s.s_division_id, s.s_division_name, s.s_company_id, s.s_company_name,
           s.s_city, s.s_county, s.s_state, s.s_gmt_offset, s.s_tax_percentage,
           p.p_response_target, p.p_channel_dmail, p.p_channel_email,
           p.p_channel_catalog, p.p_channel_tv, p.p_channel_radio,
           p.p_channel_press, p.p_channel_event, p.p_channel_demo,
           p.p_purpose, p.p_discount_active,
           CASE WHEN ss.ss_promo_sk IS NULL THEN 'N' ELSE 'Y' END AS has_promotion,
           CAST(FLOOR(ss.ss_quantity / 10) * 10 AS INTEGER) AS quantity_band
    FROM store_sales ss
    JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
    JOIN customer c ON ss.ss_customer_sk = c.c_customer_sk
    JOIN item i ON ss.ss_item_sk = i.i_item_sk
    LEFT JOIN customer_demographics ccd ON c.c_current_cdemo_sk = ccd.cd_demo_sk
    LEFT JOIN household_demographics chd ON c.c_current_hdemo_sk = chd.hd_demo_sk
    LEFT JOIN income_band ib ON chd.hd_income_band_sk = ib.ib_income_band_sk
    LEFT JOIN customer_address cca ON c.c_current_addr_sk = cca.ca_address_sk
    LEFT JOIN store s ON ss.ss_store_sk = s.s_store_sk
    LEFT JOIN promotion p ON ss.ss_promo_sk = p.p_promo_sk
)
"""

template = r"""
WITH g AS MATERIALIZED (
    SELECT {attr} AS val, manufact_id, syear, COUNT(*) AS cnt, SUM(cost) AS s1
    FROM base GROUP BY val, manufact_id, syear
),
t AS MATERIALIZED (
    SELECT y1.val, y1.syear AS year1,
           SUM(y2.s1) / SUM(y2.cnt) - SUM(y1.s1) / SUM(y1.cnt) AS delta,
           SUM(y1.cnt) + SUM(y2.cnt) AS pair_rows,
           COUNT(DISTINCT y1.manufact_id) AS manufacturers
    FROM g y1 JOIN g y2
      ON y1.val IS NOT DISTINCT FROM y2.val
     AND y1.manufact_id = y2.manufact_id AND y2.syear = y1.syear + 1
    WHERE y1.val IS NOT NULL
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
SELECT CAST(val AS VARCHAR) AS subgroup_value, target_delta, baseline_delta,
       target_delta - baseline_delta AS anomaly, target_rows, target_manufacturers
FROM scores
WHERE target_delta IS NOT NULL AND baseline_delta IS NOT NULL
  AND target_rows >= 8 AND target_manufacturers >= 4
ORDER BY anomaly DESC LIMIT 1
"""

attrs = [
    "i_brand", "i_class", "i_category", "i_size", "i_color", "i_units",
    "i_container", "i_manager_id", "c_preferred_cust_flag", "c_birth_month",
    "c_birth_country", "birth_decade", "cur_gender", "cur_marital_status",
    "cur_education_status", "cur_purchase_estimate", "cur_credit_rating",
    "cur_dep_count", "cur_dep_employed_count", "cur_dep_college_count",
    "cur_income_band_sk", "cur_buy_potential", "cur_hd_dep_count",
    "cur_vehicle_count", "ib_lower_bound", "ib_upper_bound", "cur_city",
    "cur_county", "cur_state", "cur_gmt_offset", "cur_location_type",
    "s_store_name", "s_number_employees", "s_floor_space", "s_hours",
    "s_market_id", "s_geography_class", "s_market_manager", "s_division_id",
    "s_division_name", "s_company_id", "s_company_name", "s_city", "s_county",
    "s_state", "s_gmt_offset", "s_tax_percentage", "p_response_target",
    "p_channel_dmail", "p_channel_email", "p_channel_catalog", "p_channel_tv",
    "p_channel_radio", "p_channel_press", "p_channel_event", "p_channel_demo",
    "p_purpose", "p_discount_active", "has_promotion", "quantity_band",
]

con.loop(
    template,
    prefix=prefix,
    attr=attrs,
    top_k=0.1,
    order_by=[("anomaly", "desc")],
)
