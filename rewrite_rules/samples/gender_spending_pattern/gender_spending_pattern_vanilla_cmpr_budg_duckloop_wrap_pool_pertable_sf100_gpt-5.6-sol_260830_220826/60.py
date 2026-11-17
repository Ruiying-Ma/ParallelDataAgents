import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="7GB", threads=6)
prefix = """
WITH raw AS (
    SELECT cd.cd_gender AS gender, ss.ss_net_paid AS net_paid, 'store' AS sales_channel,
           ss.ss_quantity AS quantity, ss.ss_sales_price AS sales_price,
           ss.ss_list_price AS list_price, ss.ss_wholesale_cost AS sale_wholesale_cost,
           ss.ss_ext_discount_amt AS discount_amt, ss.ss_coupon_amt AS coupon_amt,
           ss.ss_ext_tax AS tax_amt, i.i_current_price, i.i_wholesale_cost
    FROM store_sales ss
    JOIN customer_demographics cd ON cd.cd_demo_sk=ss.ss_cdemo_sk
    JOIN item i ON i.i_item_sk=ss.ss_item_sk
    UNION ALL
    SELECT cd.cd_gender, cs.cs_net_paid, 'catalog', cs.cs_quantity, cs.cs_sales_price,
           cs.cs_list_price, cs.cs_wholesale_cost, cs.cs_ext_discount_amt,
           cs.cs_coupon_amt, cs.cs_ext_tax, i.i_current_price, i.i_wholesale_cost
    FROM catalog_sales cs
    JOIN customer_demographics cd ON cd.cd_demo_sk=cs.cs_bill_cdemo_sk
    JOIN item i ON i.i_item_sk=cs.cs_item_sk
    UNION ALL
    SELECT cd.cd_gender, ws.ws_net_paid, 'web', ws.ws_quantity, ws.ws_sales_price,
           ws.ws_list_price, ws.ws_wholesale_cost, ws.ws_ext_discount_amt,
           ws.ws_coupon_amt, ws.ws_ext_tax, i.i_current_price, i.i_wholesale_cost
    FROM web_sales ws
    JOIN customer_demographics cd ON cd.cd_demo_sk=ws.ws_bill_cdemo_sk
    JOIN item i ON i.i_item_sk=ws.ws_item_sk
)
"""
con.loop(
    """
WITH cutoff AS (
 SELECT approx_quantile({attr}, {quantile}) AS v FROM raw
), dist AS (
 SELECT CASE WHEN sales_channel={channel} THEN 1 ELSE 0 END AS channel_bin,
        CASE WHEN {attr} <= v THEN 1 ELSE 0 END AS value_bin,
        100.0*SUM(net_paid) FILTER(WHERE gender='F')/(SELECT SUM(net_paid) FROM raw WHERE gender='F') AS F_pct,
        100.0*SUM(net_paid) FILTER(WHERE gender='M')/(SELECT SUM(net_paid) FROM raw WHERE gender='M') AS M_pct
 FROM raw CROSS JOIN cutoff
 GROUP BY channel_bin,value_bin
)
SELECT AVG(ABS(F_pct-M_pct)) AS avg_diff FROM dist
""",
    prefix=prefix,
    attr=[
        "i_current_price",
        "i_wholesale_cost",
        "sales_price",
        "list_price",
        "sale_wholesale_cost",
        "discount_amt",
        "coupon_amt",
        "tax_amt",
        "quantity",
    ],
    quantile=[
        0.05,
        0.1,
        0.15,
        0.2,
        0.25,
        0.3,
        0.35,
        0.4,
        0.45,
        0.5,
        0.55,
        0.6,
        0.65,
        0.7,
        0.75,
        0.8,
        0.85,
        0.9,
        0.95,
    ],
    channel=["'store'", "'catalog'", "'web'"],
    order_by=[("avg_diff", "desc")],
    top_k=0.04,
)
