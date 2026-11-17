import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)

prefix = """
WITH raw_sales AS (
    SELECT
        'store' AS channel, ss_net_paid AS net_paid, ss_quantity AS quantity,
        ss_sold_time_sk AS time_sk, ss_item_sk AS item_sk,
        ss_customer_sk AS customer_sk, ss_cdemo_sk AS cdemo_sk,
        ss_hdemo_sk AS hdemo_sk, ss_addr_sk AS addr_sk,
        ss_store_sk AS store_sk, ss_promo_sk AS promo_sk,
        NULL::INTEGER AS call_center_sk, NULL::INTEGER AS catalog_page_sk,
        NULL::INTEGER AS ship_mode_sk, NULL::INTEGER AS warehouse_sk,
        NULL::INTEGER AS web_page_sk, NULL::INTEGER AS web_site_sk,
        ss_sold_date_sk AS sold_date_sk
    FROM store_sales
    UNION ALL
    SELECT
        'catalog', cs_net_paid, cs_quantity, cs_sold_time_sk, cs_item_sk,
        cs_bill_customer_sk, cs_bill_cdemo_sk, cs_bill_hdemo_sk,
        cs_bill_addr_sk, NULL, cs_promo_sk, cs_call_center_sk,
        cs_catalog_page_sk, cs_ship_mode_sk, cs_warehouse_sk, NULL, NULL,
        cs_sold_date_sk
    FROM catalog_sales
    UNION ALL
    SELECT
        'web', ws_net_paid, ws_quantity, ws_sold_time_sk, ws_item_sk,
        ws_bill_customer_sk, ws_bill_cdemo_sk, ws_bill_hdemo_sk,
        ws_bill_addr_sk, NULL, ws_promo_sk, NULL, NULL,
        ws_ship_mode_sk, ws_warehouse_sk, ws_web_page_sk, ws_web_site_sk,
        ws_sold_date_sk
    FROM web_sales
), all_sales AS (
    SELECT
        r.*,
        cd.cd_gender AS gender,
        cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
        hd.hd_buy_potential,
        c.c_salutation, c.c_preferred_cust_flag, c.c_birth_country,
        ca.ca_street_type, ca.ca_city, ca.ca_county, ca.ca_state,
        ca.ca_country, ca.ca_location_type,
        i.i_brand, i.i_class, i.i_category, i.i_manufact, i.i_size,
        i.i_formulation, i.i_color, i.i_units, i.i_container,
        d.d_day_name, d.d_quarter_name, d.d_holiday, d.d_weekend,
        d.d_following_holiday,
        t.t_am_pm, t.t_shift, t.t_sub_shift, t.t_meal_time,
        p.p_channel_dmail, p.p_channel_email, p.p_channel_catalog,
        p.p_channel_tv, p.p_channel_radio, p.p_channel_press,
        p.p_channel_event, p.p_channel_demo, p.p_purpose,
        p.p_discount_active,
        sm.sm_type, sm.sm_code, sm.sm_carrier,
        cp.cp_department, cp.cp_type,
        s.s_hours, s.s_geography_class, s.s_division_name,
        s.s_company_name, s.s_city, s.s_county, s.s_state, s.s_country,
        wp.wp_autogen_flag, wp.wp_type,
        ws.web_class, ws.web_mkt_class, ws.web_company_name,
        ws.web_city, ws.web_county, ws.web_state, ws.web_country,
        cc.cc_class, cc.cc_hours, cc.cc_mkt_class, cc.cc_division_name,
        cc.cc_company_name, cc.cc_city, cc.cc_county, cc.cc_state,
        cc.cc_country,
        w.w_city, w.w_county, w.w_state, w.w_country
    FROM raw_sales r
    JOIN customer_demographics cd ON cd.cd_demo_sk = r.cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = r.hdemo_sk
    LEFT JOIN customer c ON c.c_customer_sk = r.customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = r.addr_sk
    LEFT JOIN item i ON i.i_item_sk = r.item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = r.sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = r.time_sk
    LEFT JOIN promotion p ON p.p_promo_sk = r.promo_sk
    LEFT JOIN ship_mode sm ON sm.sm_ship_mode_sk = r.ship_mode_sk
    LEFT JOIN catalog_page cp ON cp.cp_catalog_page_sk = r.catalog_page_sk
    LEFT JOIN store s ON s.s_store_sk = r.store_sk
    LEFT JOIN web_page wp ON wp.wp_web_page_sk = r.web_page_sk
    LEFT JOIN web_site ws ON ws.web_site_sk = r.web_site_sk
    LEFT JOIN call_center cc ON cc.cc_call_center_sk = r.call_center_sk
    LEFT JOIN warehouse w ON w.w_warehouse_sk = r.warehouse_sk
    WHERE cd.cd_gender IN ('F', 'M') AND r.net_paid IS NOT NULL
)
"""

categorical_columns = [
    'channel', 'cd_marital_status', 'cd_education_status', 'cd_credit_rating',
    'hd_buy_potential', 'c_salutation', 'c_preferred_cust_flag',
    'c_birth_country', 'ca_street_type', 'ca_city', 'ca_county', 'ca_state',
    'ca_country', 'ca_location_type', 'i_brand', 'i_class', 'i_category',
    'i_manufact', 'i_size', 'i_formulation', 'i_color', 'i_units',
    'i_container', 'd_day_name', 'd_quarter_name', 'd_holiday', 'd_weekend',
    'd_following_holiday', 't_am_pm', 't_shift', 't_sub_shift', 't_meal_time',
    'p_channel_dmail', 'p_channel_email', 'p_channel_catalog', 'p_channel_tv',
    'p_channel_radio', 'p_channel_press', 'p_channel_event', 'p_channel_demo',
    'p_purpose', 'p_discount_active', 'sm_type', 'sm_code', 'sm_carrier',
    'cp_department', 'cp_type', 's_hours', 's_geography_class',
    's_division_name', 's_company_name', 's_city', 's_county', 's_state',
    's_country', 'wp_autogen_flag', 'wp_type', 'web_class', 'web_mkt_class',
    'web_company_name', 'web_city', 'web_county', 'web_state', 'web_country',
    'cc_class', 'cc_hours', 'cc_mkt_class', 'cc_division_name',
    'cc_company_name', 'cc_city', 'cc_county', 'cc_state', 'cc_country',
    'w_city', 'w_county', 'w_state', 'w_country'
]

template = """
WITH value_spend AS (
    SELECT
        CAST({column} AS VARCHAR) AS bin_value,
        SUM(net_paid) FILTER (WHERE gender = 'F') AS f_spend,
        SUM(net_paid) FILTER (WHERE gender = 'M') AS m_spend
    FROM all_sales
    WHERE {column} IS NOT NULL
    GROUP BY {column}
), scored AS (
    SELECT
        bin_value,
        ABS(
            100.0 * f_spend / SUM(f_spend) OVER ()
            - 100.0 * m_spend / SUM(m_spend) OVER ()
        ) AS avg_diff
    FROM value_spend
    WHERE f_spend IS NOT NULL AND m_spend IS NOT NULL
)
SELECT
    ARG_MAX(bin_value, avg_diff) AS best_value,
    MAX(avg_diff) AS avg_diff
FROM scored
"""

con.loop(
    template,
    prefix=prefix,
    column=categorical_columns,
    top_k=0.08,
    order_by=[("avg_diff", "desc")],
)
