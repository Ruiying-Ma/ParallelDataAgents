import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)

prefix = """
WITH raw_sales AS (
    SELECT 'store' AS channel, ss_net_paid AS net_paid, ss_quantity AS quantity,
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
    SELECT 'catalog', cs_net_paid, cs_quantity, cs_sold_time_sk, cs_item_sk,
        cs_bill_customer_sk, cs_bill_cdemo_sk, cs_bill_hdemo_sk, cs_bill_addr_sk,
        NULL, cs_promo_sk, cs_call_center_sk, cs_catalog_page_sk,
        cs_ship_mode_sk, cs_warehouse_sk, NULL, NULL, cs_sold_date_sk
    FROM catalog_sales
    UNION ALL
    SELECT 'web', ws_net_paid, ws_quantity, ws_sold_time_sk, ws_item_sk,
        ws_bill_customer_sk, ws_bill_cdemo_sk, ws_bill_hdemo_sk, ws_bill_addr_sk,
        NULL, ws_promo_sk, NULL, NULL, ws_ship_mode_sk, ws_warehouse_sk,
        ws_web_page_sk, ws_web_site_sk, ws_sold_date_sk
    FROM web_sales
), all_sales AS (
    SELECT r.*, cd.cd_gender AS gender,
        cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count,
        cd.cd_dep_college_count, hd.hd_dep_count, hd.hd_vehicle_count,
        ib.ib_lower_bound, ib.ib_upper_bound,
        c.c_birth_day, c.c_birth_month, c.c_birth_year,
        ca.ca_gmt_offset,
        i.i_current_price, i.i_wholesale_cost,
        d.d_year, d.d_moy, d.d_dom, d.d_dow, d.d_qoy,
        t.t_hour, t.t_minute, t.t_second,
        p.p_cost, p.p_response_target,
        s.s_number_employees, s.s_floor_space, s.s_gmt_offset,
        s.s_tax_percentage,
        wp.wp_char_count, wp.wp_link_count, wp.wp_image_count,
        wp.wp_max_ad_count,
        ws.web_gmt_offset, ws.web_tax_percentage,
        cc.cc_employees, cc.cc_sq_ft, cc.cc_gmt_offset,
        cc.cc_tax_percentage,
        w.w_warehouse_sq_ft, w.w_gmt_offset
    FROM raw_sales r
    JOIN customer_demographics cd ON cd.cd_demo_sk = r.cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = r.hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer c ON c.c_customer_sk = r.customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = r.addr_sk
    LEFT JOIN item i ON i.i_item_sk = r.item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = r.sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = r.time_sk
    LEFT JOIN promotion p ON p.p_promo_sk = r.promo_sk
    LEFT JOIN store s ON s.s_store_sk = r.store_sk
    LEFT JOIN web_page wp ON wp.wp_web_page_sk = r.web_page_sk
    LEFT JOIN web_site ws ON ws.web_site_sk = r.web_site_sk
    LEFT JOIN call_center cc ON cc.cc_call_center_sk = r.call_center_sk
    LEFT JOIN warehouse w ON w.w_warehouse_sk = r.warehouse_sk
    WHERE cd.cd_gender IN ('F', 'M') AND r.net_paid IS NOT NULL
)
"""

numeric_columns = [
    'quantity', 'cd_purchase_estimate', 'cd_dep_count',
    'cd_dep_employed_count', 'cd_dep_college_count', 'hd_dep_count',
    'hd_vehicle_count', 'ib_lower_bound', 'ib_upper_bound', 'c_birth_day',
    'c_birth_month', 'c_birth_year', 'ca_gmt_offset', 'i_current_price',
    'i_wholesale_cost', 'd_year', 'd_moy', 'd_dom', 'd_dow', 'd_qoy',
    't_hour', 't_minute', 't_second', 'p_cost', 'p_response_target',
    's_number_employees', 's_floor_space', 's_gmt_offset', 's_tax_percentage',
    'wp_char_count', 'wp_link_count', 'wp_image_count', 'wp_max_ad_count',
    'web_gmt_offset', 'web_tax_percentage', 'cc_employees', 'cc_sq_ft',
    'cc_gmt_offset', 'cc_tax_percentage', 'w_warehouse_sq_ft', 'w_gmt_offset'
]

template = """
WITH totals AS (
    SELECT
        SUM(net_paid) FILTER (WHERE gender = 'F') AS total_f,
        SUM(net_paid) FILTER (WHERE gender = 'M') AS total_m
    FROM all_sales
), value_spend AS (
    SELECT
        {column} AS threshold,
        SUM(net_paid) FILTER (WHERE gender = 'F') AS f_spend,
        SUM(net_paid) FILTER (WHERE gender = 'M') AS m_spend
    FROM all_sales
    WHERE {column} IS NOT NULL
    GROUP BY {column}
), cumulative AS (
    SELECT
        threshold,
        SUM(COALESCE(f_spend, 0)) OVER (ORDER BY threshold) AS cumulative_f,
        SUM(COALESCE(m_spend, 0)) OVER (ORDER BY threshold) AS cumulative_m
    FROM value_spend
), scored AS (
    SELECT
        threshold,
        ABS(100.0 * cumulative_f / total_f - 100.0 * cumulative_m / total_m) AS avg_diff
    FROM cumulative CROSS JOIN totals
)
SELECT
    ARG_MAX(CAST(threshold AS VARCHAR), avg_diff) AS best_threshold,
    MAX(avg_diff) AS avg_diff
FROM scored
"""

con.loop(
    template,
    prefix=prefix,
    column=numeric_columns,
    top_k=0.15,
    order_by=[("avg_diff", "desc")],
)
