import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)

prefix = """
WITH raw_sales AS (
    SELECT ss_net_paid AS net_paid, ss_item_sk AS item_sk,
        ss_sold_time_sk AS time_sk, ss_cdemo_sk AS cdemo_sk,
        ss_hdemo_sk AS hdemo_sk, ss_sold_date_sk AS sold_date_sk
    FROM store_sales
    UNION ALL
    SELECT cs_net_paid, cs_item_sk, cs_sold_time_sk, cs_bill_cdemo_sk,
        cs_bill_hdemo_sk, cs_sold_date_sk
    FROM catalog_sales
    UNION ALL
    SELECT ws_net_paid, ws_item_sk, ws_sold_time_sk, ws_bill_cdemo_sk,
        ws_bill_hdemo_sk, ws_sold_date_sk
    FROM web_sales
), all_sales AS (
    SELECT r.net_paid, cd.cd_gender AS gender,
        cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
        hd.hd_buy_potential, i.i_category, i.i_size,
        d.d_day_name, t.t_shift, t.t_sub_shift, t.t_meal_time
    FROM raw_sales r
    JOIN customer_demographics cd ON cd.cd_demo_sk = r.cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = r.hdemo_sk
    LEFT JOIN item i ON i.i_item_sk = r.item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = r.sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = r.time_sk
    WHERE cd.cd_gender IN ('F', 'M') AND r.net_paid IS NOT NULL
)
"""

columns = [
    'i_category', 'i_size', 'cd_education_status', 'cd_marital_status',
    'cd_credit_rating', 'hd_buy_potential', 'd_day_name', 't_shift',
    't_sub_shift', 't_meal_time'
]
column_index = {column: index for index, column in enumerate(columns)}

template = """
WITH base AS (
    SELECT COALESCE(CAST({col1} AS VARCHAR), '__NULL__') AS value1,
        COALESCE(CAST({col2} AS VARCHAR), '__NULL__') AS value2,
        SUM(net_paid) FILTER (WHERE gender = 'F') AS f_spend,
        SUM(net_paid) FILTER (WHERE gender = 'M') AS m_spend
    FROM all_sales
    GROUP BY value1, value2
), indexed AS (
    SELECT *,
        DENSE_RANK() OVER (ORDER BY value1) - 1 AS index1,
        DENSE_RANK() OVER (ORDER BY value2) - 1 AS index2
    FROM base
), meta AS (
    SELECT MAX(index1) + 1 AS count1, MAX(index2) + 1 AS count2 FROM indexed
), masks AS (
    SELECT mask1, mask2
    FROM meta,
        LATERAL RANGE(1, CAST(POWER(2, count1 - 1) AS BIGINT)) a(mask1),
        LATERAL RANGE(1, CAST(POWER(2, count2 - 1) AS BIGINT)) b(mask2)
), grouped AS (
    SELECT mask1, mask2,
        ((mask1 >> index1) & 1) AS bin1,
        ((mask2 >> index2) & 1) AS bin2,
        SUM(COALESCE(f_spend, 0)) AS f_spend,
        SUM(COALESCE(m_spend, 0)) AS m_spend
    FROM indexed CROSS JOIN masks
    GROUP BY mask1, mask2, bin1, bin2
), dist AS (
    SELECT *,
        100.0 * f_spend / SUM(f_spend) OVER (PARTITION BY mask1, mask2) AS f_pct,
        100.0 * m_spend / SUM(m_spend) OVER (PARTITION BY mask1, mask2) AS m_pct
    FROM grouped
), scored AS (
    SELECT mask1, mask2, AVG(ABS(f_pct - m_pct)) AS avg_diff
    FROM dist GROUP BY mask1, mask2
)
SELECT
    ARG_MAX(mask1, avg_diff) AS best_mask1,
    ARG_MAX(mask2, avg_diff) AS best_mask2,
    MAX(avg_diff) AS avg_diff
FROM scored
"""

con.loop(
    template,
    prefix=prefix,
    col1=columns,
    col2=columns,
    where=lambda col1, col2: column_index[col1] < column_index[col2],
    top_k=0.1,
    order_by=[('avg_diff', 'desc')],
)
