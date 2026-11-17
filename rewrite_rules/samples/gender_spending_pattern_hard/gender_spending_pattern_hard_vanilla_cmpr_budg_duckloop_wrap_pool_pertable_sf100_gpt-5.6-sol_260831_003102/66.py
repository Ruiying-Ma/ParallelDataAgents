import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)
prefix = """
WITH all_sales AS (
 SELECT cd.cd_gender gender, ss.ss_net_paid net_paid, 'store' channel,
        i.i_category, i.i_current_price, i.i_wholesale_cost
 FROM store_sales ss
 JOIN customer_demographics cd ON cd.cd_demo_sk=ss.ss_cdemo_sk
 JOIN item i ON i.i_item_sk=ss.ss_item_sk
 WHERE cd.cd_gender IN ('F','M') AND ss.ss_net_paid IS NOT NULL
 UNION ALL
 SELECT cd.cd_gender, cs.cs_net_paid, 'catalog', i.i_category, i.i_current_price, i.i_wholesale_cost
 FROM catalog_sales cs
 JOIN customer_demographics cd ON cd.cd_demo_sk=cs.cs_bill_cdemo_sk
 JOIN item i ON i.i_item_sk=cs.cs_item_sk
 WHERE cd.cd_gender IN ('F','M') AND cs.cs_net_paid IS NOT NULL
 UNION ALL
 SELECT cd.cd_gender, ws.ws_net_paid, 'web', i.i_category, i.i_current_price, i.i_wholesale_cost
 FROM web_sales ws
 JOIN customer_demographics cd ON cd.cd_demo_sk=ws.ws_bill_cdemo_sk
 JOIN item i ON i.i_item_sk=ws.ws_item_sk
 WHERE cd.cd_gender IN ('F','M') AND ws.ws_net_paid IS NOT NULL
)
"""
channels = [
    "CASE WHEN channel='store' THEN 1 ELSE 0 END",
    "CASE WHEN channel='web' THEN 1 ELSE 0 END",
]
categories = [
    "CASE WHEN i_category IN ('Men','Women','Children') THEN 1 ELSE 0 END",
    "CASE WHEN i_category IN ('Men','Women') THEN 1 ELSE 0 END",
    "CASE WHEN i_category IN ('Jewelry','Women','Shoes') THEN 1 ELSE 0 END",
    "CASE WHEN i_category IN ('Books','Music','Electronics') THEN 1 ELSE 0 END",
]
prices = [
    "CASE WHEN i_current_price>=2.12 THEN 1 ELSE 0 END",
    "CASE WHEN i_current_price>=4.18 THEN 1 ELSE 0 END",
    "CASE WHEN i_current_price>=7.50 THEN 1 ELSE 0 END",
    "CASE WHEN i_wholesale_cost>=1.14 THEN 1 ELSE 0 END",
    "CASE WHEN i_wholesale_cost>=2.36 THEN 1 ELSE 0 END",
    "CASE WHEN i_wholesale_cost>=4.31 THEN 1 ELSE 0 END",
]
con.loop(
    """
WITH dist0 AS (
 SELECT {channel_bin} channel_bin, {category_bin} category_bin, {price_bin} price_bin,
        SUM(net_paid) FILTER(WHERE gender='F') f_paid,
        SUM(net_paid) FILTER(WHERE gender='M') m_paid
 FROM all_sales GROUP BY 1,2,3
), dist AS (
 SELECT *,100.0*f_paid/SUM(f_paid) OVER() f_pct,100.0*m_paid/SUM(m_paid) OVER() m_pct
 FROM dist0
)
SELECT AVG(ABS(f_pct-m_pct)) avg_diff,
       MIN(ABS(f_pct-m_pct)) min_diff,
       MAX(ABS(f_pct-m_pct)) max_diff,
       COUNT(*) group_count,
       COUNT(*) FILTER(WHERE f_paid IS NOT NULL AND m_paid IS NOT NULL) valid_groups
FROM dist
""",
    prefix=prefix,
    channel_bin=channels,
    category_bin=categories,
    price_bin=prices,
    top_k=0.25,
    order_by=[("valid_groups", "desc"), ("avg_diff", "desc")],
)
