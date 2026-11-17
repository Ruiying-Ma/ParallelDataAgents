import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)

prefix = """
WITH raw_sales AS (
    SELECT 'store' AS channel, ss_net_paid AS net_paid, ss_item_sk AS item_sk,
        ss_sold_date_sk AS date_sk, ss_sold_time_sk AS time_sk,
        ss_cdemo_sk AS cdemo_sk, ss_hdemo_sk AS hdemo_sk,
        ss_promo_sk AS promo_sk, NULL::INTEGER AS ship_mode_sk,
        NULL::INTEGER AS catalog_page_sk
    FROM store_sales
    UNION ALL
    SELECT 'catalog', cs_net_paid, cs_item_sk, cs_sold_date_sk,
        cs_sold_time_sk, cs_bill_cdemo_sk, cs_bill_hdemo_sk, cs_promo_sk,
        cs_ship_mode_sk, cs_catalog_page_sk
    FROM catalog_sales
    UNION ALL
    SELECT 'web', ws_net_paid, ws_item_sk, ws_sold_date_sk,
        ws_sold_time_sk, ws_bill_cdemo_sk, ws_bill_hdemo_sk, ws_promo_sk,
        ws_ship_mode_sk, NULL
    FROM web_sales
), all_sales AS (
    SELECT r.*, cd.cd_gender AS gender, cd.cd_marital_status,
        cd.cd_education_status, cd.cd_credit_rating, hd.hd_buy_potential,
        i.i_class, i.i_category, i.i_size, i.i_color, i.i_units, i.i_container,
        d.d_day_name, d.d_quarter_name, t.t_shift, t.t_sub_shift,
        t.t_meal_time, p.p_purpose, sm.sm_type, sm.sm_code, sm.sm_carrier,
        cp.cp_department, cp.cp_type
    FROM raw_sales r
    JOIN customer_demographics cd ON cd.cd_demo_sk = r.cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = r.hdemo_sk
    LEFT JOIN item i ON i.i_item_sk = r.item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = r.date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = r.time_sk
    LEFT JOIN promotion p ON p.p_promo_sk = r.promo_sk
    LEFT JOIN ship_mode sm ON sm.sm_ship_mode_sk = r.ship_mode_sk
    LEFT JOIN catalog_page cp ON cp.cp_catalog_page_sk = r.catalog_page_sk
    WHERE cd.cd_gender IN ('F', 'M') AND r.net_paid IS NOT NULL
)
"""

columns = [
    'channel', 'cd_marital_status', 'cd_education_status', 'cd_credit_rating',
    'hd_buy_potential', 'i_class', 'i_category', 'i_size', 'i_color',
    'i_units', 'i_container', 'd_day_name', 'd_quarter_name', 't_shift',
    't_sub_shift', 't_meal_time', 'p_purpose', 'sm_type', 'sm_code',
    'sm_carrier', 'cp_department', 'cp_type'
]

con.loop(
    """
    SELECT COUNT(DISTINCT {column}) AS cardinality,
           LIST(DISTINCT CAST({column} AS VARCHAR) ORDER BY CAST({column} AS VARCHAR)) AS observed_values
    FROM all_sales
    WHERE {column} IS NOT NULL
    """,
    prefix=prefix,
    column=columns,
    order_by=[('cardinality', 'asc')],
)
