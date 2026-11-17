import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)

candidates = [f"current_price <= {value / 4:.2f}" for value in range(2, 81)] + [
    f"wholesale_cost <= {value / 4:.2f}" for value in range(1, 41)
]

query = r"""
WITH all_sales AS (
    SELECT ss.ss_net_paid::DOUBLE AS net_paid, cd.cd_gender AS gender,
           i.i_current_price::DOUBLE AS current_price,
           i.i_wholesale_cost::DOUBLE AS wholesale_cost
    FROM store_sales ss
    JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    JOIN item i ON i.i_item_sk = ss.ss_item_sk
    UNION ALL
    SELECT cs.cs_net_paid::DOUBLE, cd.cd_gender,
           i.i_current_price::DOUBLE, i.i_wholesale_cost::DOUBLE
    FROM catalog_sales cs
    JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
    JOIN item i ON i.i_item_sk = cs.cs_item_sk
    UNION ALL
    SELECT ws.ws_net_paid::DOUBLE, cd.cd_gender,
           i.i_current_price::DOUBLE, i.i_wholesale_cost::DOUBLE
    FROM web_sales ws
    JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
    JOIN item i ON i.i_item_sk = ws.ws_item_sk
), binned AS (
    SELECT gender, net_paid,
           CASE WHEN {candidate} THEN 0 ELSE 1 END AS price_band
    FROM all_sales
    WHERE gender IN ('F','M') AND net_paid IS NOT NULL
), dist AS (
    SELECT price_band,
           100.0 * SUM(net_paid) FILTER (WHERE gender='F') /
             (SELECT SUM(net_paid) FROM binned WHERE gender='F') AS f_pct,
           100.0 * SUM(net_paid) FILTER (WHERE gender='M') /
             (SELECT SUM(net_paid) FROM binned WHERE gender='M') AS m_pct
    FROM binned GROUP BY price_band
)
SELECT AVG(ABS(f_pct-m_pct)) AS avg_diff, COUNT(*) AS group_count
FROM dist
"""

con.loop(
    query,
    candidate=candidates,
    top_k=0.02,
    order_by=[("avg_diff", "desc")],
)
