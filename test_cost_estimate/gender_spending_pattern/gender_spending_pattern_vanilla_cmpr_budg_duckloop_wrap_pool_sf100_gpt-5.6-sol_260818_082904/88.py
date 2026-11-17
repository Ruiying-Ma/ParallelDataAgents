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
    SELECT r.net_paid, cd.cd_gender AS gender,
           i.i_current_price, i.i_wholesale_cost, t.t_hour
    FROM raw_sales r
    JOIN customer_demographics cd ON cd.cd_demo_sk = r.cdemo_sk
    JOIN item i ON i.i_item_sk = r.item_sk
    JOIN time_dim t ON t.t_time_sk = r.time_sk
    WHERE cd.cd_gender IN ('F', 'M') AND r.net_paid IS NOT NULL
)
"""

quantiles = [round(value / 20, 2) for value in range(1, 20)]

template = """
WITH binned AS (
    SELECT gender, net_paid,
        struct_pack(
            high_price := {price_col} >= QUANTILE_CONT({price_col}, {price_q}) OVER (),
            late_hour := t_hour >= QUANTILE_CONT(t_hour, {hour_q}) OVER ()
        ) AS group_key
    FROM all_sales
), grouped AS (
    SELECT group_key,
        SUM(net_paid) FILTER (WHERE gender = 'F') AS f_spend,
        SUM(net_paid) FILTER (WHERE gender = 'M') AS m_spend
    FROM binned GROUP BY group_key
), dist AS (
    SELECT *,
        100.0 * f_spend / SUM(f_spend) OVER () AS f_pct,
        100.0 * m_spend / SUM(m_spend) OVER () AS m_pct
    FROM grouped
)
SELECT AVG(ABS(f_pct - m_pct)) AS avg_diff FROM dist
"""

con.loop(
    template,
    prefix=prefix,
    price_col=['i_current_price', 'i_wholesale_cost'],
    price_q=quantiles,
    hour_q=quantiles,
    top_k=0.02,
    order_by=[('avg_diff', 'desc')],
)
