import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)

prefix = """
WITH raw_sales AS (
    SELECT ss_net_paid AS net_paid, ss_item_sk AS item_sk,
           ss_sold_time_sk AS time_sk, ss_cdemo_sk AS cdemo_sk
    FROM store_sales
    UNION ALL
    SELECT cs_net_paid, cs_item_sk, cs_sold_time_sk, cs_bill_cdemo_sk
    FROM catalog_sales
    UNION ALL
    SELECT ws_net_paid, ws_item_sk, ws_sold_time_sk, ws_bill_cdemo_sk
    FROM web_sales
), all_sales AS (
    SELECT r.net_paid, cd.cd_gender AS gender, i.i_current_price,
           t.t_shift, t.t_sub_shift, t.t_meal_time
    FROM raw_sales r
    JOIN customer_demographics cd ON cd.cd_demo_sk = r.cdemo_sk
    JOIN item i ON i.i_item_sk = r.item_sk
    JOIN time_dim t ON t.t_time_sk = r.time_sk
    WHERE cd.cd_gender IN ('F', 'M')
      AND r.net_paid IS NOT NULL
      AND i.i_current_price IS NOT NULL
)
"""

template = """
WITH base AS (
    SELECT i_current_price AS price,
        COALESCE(CAST({time_col} AS VARCHAR), '__NULL__') AS time_value,
        SUM(net_paid) FILTER (WHERE gender = 'F') AS f_spend,
        SUM(net_paid) FILTER (WHERE gender = 'M') AS m_spend
    FROM all_sales
    GROUP BY price, time_value
), indexed AS (
    SELECT *, DENSE_RANK() OVER (ORDER BY time_value) - 1 AS value_index
    FROM base
), values_meta AS (
    SELECT MAX(value_index) + 1 AS value_count FROM indexed
), price_values AS (
    SELECT DISTINCT price AS threshold FROM indexed
), grid AS (
    SELECT p.threshold, v.value_index,
        SUM(COALESCE(i.f_spend, 0)) FILTER (WHERE i.price <= p.threshold) AS low_f,
        SUM(COALESCE(i.m_spend, 0)) FILTER (WHERE i.price <= p.threshold) AS low_m,
        SUM(COALESCE(i.f_spend, 0)) AS total_f_value,
        SUM(COALESCE(i.m_spend, 0)) AS total_m_value
    FROM price_values p
    CROSS JOIN (SELECT DISTINCT value_index FROM indexed) v
    LEFT JOIN indexed i ON i.value_index = v.value_index
    GROUP BY p.threshold, v.value_index
), masks AS (
    SELECT mask
    FROM values_meta,
         LATERAL RANGE(1, CAST(POWER(2, value_count - 1) AS BIGINT)) r(mask)
), four_groups AS (
    SELECT g.threshold, m.mask,
        ((m.mask >> g.value_index) & 1) AS time_bin,
        SUM(g.low_f) AS low_f,
        SUM(g.low_m) AS low_m,
        SUM(g.total_f_value - g.low_f) AS high_f,
        SUM(g.total_m_value - g.low_m) AS high_m
    FROM grid g CROSS JOIN masks m
    GROUP BY g.threshold, m.mask, time_bin
), unpivoted AS (
    SELECT threshold, mask, time_bin, 0 AS high_price, low_f AS f_spend, low_m AS m_spend
    FROM four_groups
    UNION ALL
    SELECT threshold, mask, time_bin, 1, high_f, high_m
    FROM four_groups
), dist AS (
    SELECT *,
        100.0 * f_spend / SUM(f_spend) OVER (PARTITION BY threshold, mask) AS f_pct,
        100.0 * m_spend / SUM(m_spend) OVER (PARTITION BY threshold, mask) AS m_pct
    FROM unpivoted
), scored AS (
    SELECT threshold, mask, AVG(ABS(f_pct - m_pct)) AS avg_diff
    FROM dist
    GROUP BY threshold, mask
)
SELECT
    ARG_MAX(CAST(threshold AS VARCHAR), avg_diff) AS best_threshold,
    ARG_MAX(mask, avg_diff) AS best_mask,
    MAX(avg_diff) AS avg_diff
FROM scored
"""

con.loop(
    template,
    prefix=prefix,
    time_col=['t_shift', 't_sub_shift', 't_meal_time'],
    order_by=[('avg_diff', 'desc')],
)
