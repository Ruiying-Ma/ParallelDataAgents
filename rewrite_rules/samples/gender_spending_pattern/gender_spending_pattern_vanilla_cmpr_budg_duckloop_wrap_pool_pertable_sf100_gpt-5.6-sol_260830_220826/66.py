import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="7GB", threads=6)
prefix = """
WITH raw AS (
    SELECT cd.cd_gender AS gender, ss.ss_net_paid AS net_paid, 'store' AS sales_channel,
           i.i_current_price
    FROM store_sales ss
    JOIN customer_demographics cd ON cd.cd_demo_sk=ss.ss_cdemo_sk
    JOIN item i ON i.i_item_sk=ss.ss_item_sk
    UNION ALL
    SELECT cd.cd_gender, cs.cs_net_paid, 'catalog', i.i_current_price
    FROM catalog_sales cs
    JOIN customer_demographics cd ON cd.cd_demo_sk=cs.cs_bill_cdemo_sk
    JOIN item i ON i.i_item_sk=cs.cs_item_sk
    UNION ALL
    SELECT cd.cd_gender, ws.ws_net_paid, 'web', i.i_current_price
    FROM web_sales ws
    JOIN customer_demographics cd ON cd.cd_demo_sk=ws.ws_bill_cdemo_sk
    JOIN item i ON i.i_item_sk=ws.ws_item_sk
)
"""
con.loop(
    """
WITH dist AS (
 SELECT CASE WHEN sales_channel={channel} THEN 1 ELSE 0 END AS channel_bin,
        CASE WHEN i_current_price <= {cutoff} THEN 1 ELSE 0 END AS price_bin,
        100.0*SUM(net_paid) FILTER(WHERE gender='F')/(SELECT SUM(net_paid) FROM raw WHERE gender='F') AS F_pct,
        100.0*SUM(net_paid) FILTER(WHERE gender='M')/(SELECT SUM(net_paid) FROM raw WHERE gender='M') AS M_pct
 FROM raw
 GROUP BY channel_bin,price_bin
)
SELECT AVG(ABS(F_pct-M_pct)) AS avg_diff FROM dist
""",
    prefix=prefix,
    cutoff=[x / 2 for x in range(2, 201)],
    channel=["'store'", "'catalog'", "'web'"],
    order_by=[("avg_diff", "desc")],
    top_k=0.03,
)
