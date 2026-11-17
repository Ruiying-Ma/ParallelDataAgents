import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)

prefix = """
WITH raw_sales AS (
    SELECT 'store' AS channel, ss_net_paid AS net_paid,
        ss_store_sk AS store_sk, ss_item_sk AS item_sk,
        ss_sold_time_sk AS time_sk, ss_cdemo_sk AS cdemo_sk,
        NULL::INTEGER AS call_center_sk, NULL::INTEGER AS catalog_page_sk,
        NULL::INTEGER AS ship_mode_sk, NULL::INTEGER AS warehouse_sk,
        NULL::INTEGER AS web_page_sk, NULL::INTEGER AS web_site_sk
    FROM store_sales
    UNION ALL
    SELECT 'catalog', cs_net_paid, NULL, cs_item_sk, cs_sold_time_sk,
        cs_bill_cdemo_sk, cs_call_center_sk, cs_catalog_page_sk,
        cs_ship_mode_sk, cs_warehouse_sk, NULL, NULL
    FROM catalog_sales
    UNION ALL
    SELECT 'web', ws_net_paid, NULL, ws_item_sk, ws_sold_time_sk,
        ws_bill_cdemo_sk, NULL, NULL, ws_ship_mode_sk, ws_warehouse_sk,
        ws_web_page_sk, ws_web_site_sk
    FROM web_sales
), all_sales AS (
    SELECT r.*, cd.cd_gender AS gender,
        i.i_current_price, t.t_shift, t.t_sub_shift, t.t_meal_time,
        sm.sm_type, sm.sm_code, cp.cp_type,
        s.s_hours, s.s_division_name, s.s_company_name, s.s_state,
        wp.wp_autogen_flag, wp.wp_type,
        ws.web_class, ws.web_company_name, ws.web_state,
        cc.cc_class, cc.cc_hours, cc.cc_division_name, cc.cc_company_name,
        cc.cc_state, w.w_state
    FROM raw_sales r
    JOIN customer_demographics cd ON cd.cd_demo_sk = r.cdemo_sk
    LEFT JOIN item i ON i.i_item_sk = r.item_sk
    LEFT JOIN time_dim t ON t.t_time_sk = r.time_sk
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

category_columns = [
    'sm_type', 'sm_code', 'cp_type', 's_hours', 's_division_name',
    's_company_name', 's_state', 'wp_autogen_flag', 'wp_type', 'web_class',
    'web_company_name', 'web_state', 'cc_class', 'cc_hours',
    'cc_division_name', 'cc_company_name', 'cc_state', 'w_state'
]

second_bins = [
    "channel = 'store'", "channel = 'catalog'", "channel = 'web'",
    "t_shift = 'first'", "t_shift = 'second'", "t_shift = 'third'",
    "t_sub_shift IN ('morning', 'afternoon')",
    "t_meal_time IN ('breakfast', 'lunch')",
    "i_current_price >= MEDIAN(i_current_price) OVER ()",
]

template = """
WITH initially_binned AS (
    SELECT gender, net_paid,
        COALESCE(CAST({category_col} AS VARCHAR), '__NULL__') AS category_value,
        COALESCE(({second_bin}), FALSE) AS second_bin
    FROM all_sales
), base_agg AS (
    SELECT category_value, second_bin,
        SUM(net_paid) FILTER (WHERE gender = 'F') AS f_spend,
        SUM(net_paid) FILTER (WHERE gender = 'M') AS m_spend
    FROM initially_binned GROUP BY category_value, second_bin
), value_indexes AS (
    SELECT *, DENSE_RANK() OVER (ORDER BY category_value) - 1 AS value_index
    FROM base_agg
), meta AS (
    SELECT MAX(value_index) + 1 AS value_count FROM value_indexes
), masks AS (
    SELECT mask
    FROM meta, LATERAL RANGE(1, CAST(POWER(2, value_count - 1) AS BIGINT)) r(mask)
    WHERE value_count <= 13
), grouped AS (
    SELECT mask, ((mask >> value_index) & 1) AS category_bin, second_bin,
        SUM(COALESCE(f_spend, 0)) AS f_spend,
        SUM(COALESCE(m_spend, 0)) AS m_spend
    FROM value_indexes CROSS JOIN masks
    GROUP BY mask, category_bin, second_bin
), dist AS (
    SELECT *,
        100.0 * f_spend / SUM(f_spend) OVER (PARTITION BY mask) AS f_pct,
        100.0 * m_spend / SUM(m_spend) OVER (PARTITION BY mask) AS m_pct
    FROM grouped
), scored AS (
    SELECT mask, AVG(ABS(f_pct - m_pct)) AS avg_diff
    FROM dist GROUP BY mask
)
SELECT ARG_MAX(mask, avg_diff) AS best_mask, MAX(avg_diff) AS avg_diff
FROM scored
"""

con.loop(
    template,
    prefix=prefix,
    category_col=category_columns,
    second_bin=second_bins,
    top_k=0.05,
    order_by=[('avg_diff', 'desc')],
)
