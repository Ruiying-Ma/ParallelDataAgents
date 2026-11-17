import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)

channel_splits = [
    "CASE WHEN channel = 'store' THEN 1 ELSE 0 END",
    "CASE WHEN channel = 'catalog' THEN 1 ELSE 0 END",
    "CASE WHEN channel = 'web' THEN 1 ELSE 0 END",
]
quantiles = [round(value / 1000, 3) for value in range(350, 651, 5)]

query = r"""
WITH all_sales AS (
    SELECT 'store' AS channel, ss.ss_net_paid::DOUBLE AS net_paid,
           cd.cd_gender AS gender, i.i_current_price::DOUBLE AS current_price
    FROM store_sales ss
    JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    JOIN item i ON i.i_item_sk = ss.ss_item_sk
    UNION ALL
    SELECT 'catalog', cs.cs_net_paid::DOUBLE, cd.cd_gender,
           i.i_current_price::DOUBLE
    FROM catalog_sales cs
    JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
    JOIN item i ON i.i_item_sk = cs.cs_item_sk
    UNION ALL
    SELECT 'web', ws.ws_net_paid::DOUBLE, cd.cd_gender,
           i.i_current_price::DOUBLE
    FROM web_sales ws
    JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
    JOIN item i ON i.i_item_sk = ws.ws_item_sk
), threshold AS (
    SELECT quantile_cont(current_price, {quantile}) AS price_cut
    FROM all_sales
    WHERE current_price IS NOT NULL
), binned AS (
    SELECT gender, net_paid, {channel_split} AS channel_band,
           CASE WHEN current_price <= price_cut THEN 1 ELSE 0 END AS price_band
    FROM all_sales CROSS JOIN threshold
    WHERE gender IN ('F','M') AND net_paid IS NOT NULL
), dist AS (
    SELECT channel_band, price_band,
           SUM(net_paid) FILTER (WHERE gender='F') AS f_spend,
           SUM(net_paid) FILTER (WHERE gender='M') AS m_spend,
           100.0 * SUM(net_paid) FILTER (WHERE gender='F') /
             (SELECT SUM(net_paid) FROM binned WHERE gender='F') AS f_pct,
           100.0 * SUM(net_paid) FILTER (WHERE gender='M') /
             (SELECT SUM(net_paid) FROM binned WHERE gender='M') AS m_pct
    FROM binned GROUP BY channel_band, price_band
)
SELECT CASE WHEN COUNT(*) = 4 AND COUNT(f_spend) = 4 AND COUNT(m_spend) = 4
            THEN AVG(ABS(f_pct-m_pct)) ELSE 0 END AS avg_diff,
       MIN((SELECT price_cut FROM threshold)) AS price_cut,
       COUNT(*) AS group_count
FROM dist
"""

con.loop(
    query,
    channel_split=channel_splits,
    quantile=quantiles,
    top_k=0.01,
    order_by=[("avg_diff", "desc")],
)
