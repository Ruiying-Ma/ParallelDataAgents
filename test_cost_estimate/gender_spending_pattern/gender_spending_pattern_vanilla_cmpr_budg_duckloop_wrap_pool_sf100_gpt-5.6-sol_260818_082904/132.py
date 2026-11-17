import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)

prefix = """
WITH raw_sales AS (
    SELECT ss_net_paid AS net_paid, ss_quantity AS quantity,
        ss_sold_time_sk AS time_sk, ss_item_sk AS item_sk,
        ss_customer_sk AS customer_sk, ss_cdemo_sk AS cdemo_sk,
        ss_hdemo_sk AS hdemo_sk, ss_addr_sk AS addr_sk,
        ss_sold_date_sk AS sold_date_sk
    FROM store_sales
    UNION ALL
    SELECT cs_net_paid, cs_quantity, cs_sold_time_sk, cs_item_sk,
        cs_bill_customer_sk, cs_bill_cdemo_sk, cs_bill_hdemo_sk,
        cs_bill_addr_sk, cs_sold_date_sk
    FROM catalog_sales
    UNION ALL
    SELECT ws_net_paid, ws_quantity, ws_sold_time_sk, ws_item_sk,
        ws_bill_customer_sk, ws_bill_cdemo_sk, ws_bill_hdemo_sk,
        ws_bill_addr_sk, ws_sold_date_sk
    FROM web_sales
), all_sales AS (
    SELECT r.*, cd.cd_gender AS gender,
        cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count,
        cd.cd_dep_college_count, hd.hd_dep_count, hd.hd_vehicle_count,
        ib.ib_lower_bound, c.c_birth_month, c.c_birth_year,
        ca.ca_gmt_offset, i.i_current_price, i.i_wholesale_cost,
        d.d_year, d.d_moy, d.d_dom, d.d_dow, d.d_qoy,
        t.t_hour, t.t_minute
    FROM raw_sales r
    JOIN customer_demographics cd ON cd.cd_demo_sk = r.cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = r.hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer c ON c.c_customer_sk = r.customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = r.addr_sk
    LEFT JOIN item i ON i.i_item_sk = r.item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = r.sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = r.time_sk
    WHERE cd.cd_gender IN ('F', 'M') AND r.net_paid IS NOT NULL
)
"""

columns = [
    'quantity', 'cd_purchase_estimate', 'cd_dep_count',
    'cd_dep_employed_count', 'cd_dep_college_count', 'hd_dep_count',
    'hd_vehicle_count', 'ib_lower_bound', 'c_birth_month', 'c_birth_year',
    'ca_gmt_offset', 'i_current_price', 'i_wholesale_cost', 'd_year', 'd_moy',
    'd_dom', 'd_dow', 'd_qoy', 't_hour', 't_minute'
]
column_index = {column: index for index, column in enumerate(columns)}

template = """
WITH ranked AS (
    SELECT gender, net_paid,
        NTILE(20) OVER (ORDER BY {col1} NULLS FIRST) AS bucket1,
        NTILE(20) OVER (ORDER BY {col2} NULLS FIRST) AS bucket2
    FROM all_sales
), cells AS (
    SELECT bucket1, bucket2,
        SUM(net_paid) FILTER (WHERE gender = 'F') AS f_spend,
        SUM(net_paid) FILTER (WHERE gender = 'M') AS m_spend
    FROM ranked GROUP BY bucket1, bucket2
), thresholds AS (
    SELECT threshold1, threshold2
    FROM RANGE(1, 20) a(threshold1)
    CROSS JOIN RANGE(1, 20) b(threshold2)
), grouped AS (
    SELECT threshold1, threshold2,
        CAST(bucket1 > threshold1 AS INTEGER) AS bin1,
        CAST(bucket2 > threshold2 AS INTEGER) AS bin2,
        SUM(COALESCE(f_spend, 0)) AS f_spend,
        SUM(COALESCE(m_spend, 0)) AS m_spend
    FROM cells CROSS JOIN thresholds
    GROUP BY threshold1, threshold2, bin1, bin2
), dist AS (
    SELECT *,
        100.0 * f_spend / SUM(f_spend) OVER (PARTITION BY threshold1, threshold2) AS f_pct,
        100.0 * m_spend / SUM(m_spend) OVER (PARTITION BY threshold1, threshold2) AS m_pct
    FROM grouped
), scored AS (
    SELECT threshold1, threshold2, AVG(ABS(f_pct - m_pct)) AS avg_diff
    FROM dist GROUP BY threshold1, threshold2
)
SELECT
    ARG_MAX(threshold1, avg_diff) AS best_twentieth1,
    ARG_MAX(threshold2, avg_diff) AS best_twentieth2,
    MAX(avg_diff) AS avg_diff
FROM scored
"""

con.loop(
    template,
    prefix=prefix,
    col1=columns,
    col2=columns,
    where=lambda col1, col2: column_index[col1] < column_index[col2],
    top_k=0.05,
    order_by=[('avg_diff', 'desc')],
)
