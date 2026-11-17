import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)

expressions = [
    "channel",
    "i_category",
    "i_class",
    "i_color",
    "i_size",
    "i_units",
    "i_container",
    "d_day_name",
    "d_moy",
    "d_qoy",
    "d_holiday",
    "d_weekend",
    "t_hour",
    "t_am_pm",
    "t_meal_time",
    "p_purpose",
    "p_discount_active",
    "p_channel_dmail",
    "p_channel_email",
    "p_channel_catalog",
    "p_channel_tv",
    "p_channel_radio",
    "p_channel_press",
    "p_channel_event",
    "p_channel_demo",
    "ca_location_type",
    "ca_state",
    "ca_country",
    "ship_mode_type",
    "ship_carrier",
    "ship_code",
    "page_department",
    "page_type",
    "cd_marital_status",
    "cd_education_status",
    "cd_credit_rating",
    "cd_dep_count",
    "cd_dep_employed_count",
    "cd_dep_college_count",
    "hd_buy_potential",
    "hd_dep_count",
    "hd_vehicle_count",
]

con.loop(
    """
    WITH all_sales AS (
        SELECT ss.ss_net_paid AS net_paid, cd.cd_gender AS gender, 'store' AS channel,
               i.i_category, i.i_class, i.i_color, i.i_size, i.i_units, i.i_container,
               d.d_day_name, d.d_moy, d.d_qoy, d.d_holiday, d.d_weekend,
               t.t_hour, t.t_am_pm, t.t_meal_time,
               p.p_purpose, p.p_discount_active, p.p_channel_dmail, p.p_channel_email,
               p.p_channel_catalog, p.p_channel_tv, p.p_channel_radio, p.p_channel_press,
               p.p_channel_event, p.p_channel_demo,
               ca.ca_location_type, ca.ca_state, ca.ca_country,
               NULL::VARCHAR AS ship_mode_type, NULL::VARCHAR AS ship_carrier,
               NULL::VARCHAR AS ship_code, NULL::VARCHAR AS page_department,
               NULL::VARCHAR AS page_type,
               cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
               cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
               hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count
        FROM store_sales ss
        JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
        JOIN item i ON i.i_item_sk = ss.ss_item_sk
        JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
        JOIN time_dim t ON t.t_time_sk = ss.ss_sold_time_sk
        LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
        LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
        WHERE ss.ss_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT cs.cs_net_paid, cd.cd_gender, 'catalog',
               i.i_category, i.i_class, i.i_color, i.i_size, i.i_units, i.i_container,
               d.d_day_name, d.d_moy, d.d_qoy, d.d_holiday, d.d_weekend,
               t.t_hour, t.t_am_pm, t.t_meal_time,
               p.p_purpose, p.p_discount_active, p.p_channel_dmail, p.p_channel_email,
               p.p_channel_catalog, p.p_channel_tv, p.p_channel_radio, p.p_channel_press,
               p.p_channel_event, p.p_channel_demo,
               ca.ca_location_type, ca.ca_state, ca.ca_country,
               sm.sm_type, sm.sm_carrier, sm.sm_code,
               cp.cp_department, cp.cp_type,
               cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
               cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
               hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count
        FROM catalog_sales cs
        JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
        JOIN item i ON i.i_item_sk = cs.cs_item_sk
        JOIN date_dim d ON d.d_date_sk = cs.cs_sold_date_sk
        JOIN time_dim t ON t.t_time_sk = cs.cs_sold_time_sk
        LEFT JOIN promotion p ON p.p_promo_sk = cs.cs_promo_sk
        LEFT JOIN customer_address ca ON ca.ca_address_sk = cs.cs_bill_addr_sk
        LEFT JOIN ship_mode sm ON sm.sm_ship_mode_sk = cs.cs_ship_mode_sk
        LEFT JOIN catalog_page cp ON cp.cp_catalog_page_sk = cs.cs_catalog_page_sk
        WHERE cs.cs_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT ws.ws_net_paid, cd.cd_gender, 'web',
               i.i_category, i.i_class, i.i_color, i.i_size, i.i_units, i.i_container,
               d.d_day_name, d.d_moy, d.d_qoy, d.d_holiday, d.d_weekend,
               t.t_hour, t.t_am_pm, t.t_meal_time,
               p.p_purpose, p.p_discount_active, p.p_channel_dmail, p.p_channel_email,
               p.p_channel_catalog, p.p_channel_tv, p.p_channel_radio, p.p_channel_press,
               p.p_channel_event, p.p_channel_demo,
               ca.ca_location_type, ca.ca_state, ca.ca_country,
               sm.sm_type, sm.sm_carrier, sm.sm_code,
               NULL::VARCHAR, wp.wp_type,
               cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
               cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
               hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count
        FROM web_sales ws
        JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = ws.ws_bill_hdemo_sk
        JOIN item i ON i.i_item_sk = ws.ws_item_sk
        JOIN date_dim d ON d.d_date_sk = ws.ws_sold_date_sk
        JOIN time_dim t ON t.t_time_sk = ws.ws_sold_time_sk
        LEFT JOIN promotion p ON p.p_promo_sk = ws.ws_promo_sk
        LEFT JOIN customer_address ca ON ca.ca_address_sk = ws.ws_bill_addr_sk
        LEFT JOIN ship_mode sm ON sm.sm_ship_mode_sk = ws.ws_ship_mode_sk
        LEFT JOIN web_page wp ON wp.wp_web_page_sk = ws.ws_web_page_sk
        WHERE ws.ws_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
    ), dist AS (
        SELECT CAST(({expr}) AS VARCHAR) AS value,
               100.0 * SUM(net_paid) FILTER (WHERE gender = 'F')
                   / SUM(SUM(net_paid) FILTER (WHERE gender = 'F')) OVER () AS f_pct,
               100.0 * SUM(net_paid) FILTER (WHERE gender = 'M')
                   / SUM(SUM(net_paid) FILTER (WHERE gender = 'M')) OVER () AS m_pct
        FROM all_sales
        WHERE ({expr}) IS NOT NULL
        GROUP BY value
    ), diffs AS (
        SELECT value, ABS(f_pct - m_pct) AS diff, LEAST(f_pct, m_pct) AS min_pct
        FROM dist
    )
    SELECT MAX(diff) AS best_binary_avg_diff,
           arg_max(value, diff) AS best_value,
           arg_max(min_pct, diff) AS best_value_min_pct,
           AVG(diff) AS raw_level_avg_diff,
           COUNT(*) AS value_count
    FROM diffs
    """,
    expr=expressions,
    top_k=0.25,
    order_by=[("best_binary_avg_diff", "desc")],
)
