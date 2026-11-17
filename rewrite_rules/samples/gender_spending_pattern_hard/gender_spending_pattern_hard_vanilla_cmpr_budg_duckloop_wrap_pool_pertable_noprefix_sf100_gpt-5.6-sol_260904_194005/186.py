import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)
attrs = [
    "p_channel_dmail",
    "p_channel_email",
    "p_channel_catalog",
    "p_channel_tv",
    "p_channel_radio",
    "p_channel_press",
    "p_channel_event",
    "p_channel_demo",
]
exprs = [f"COALESCE({x}, 'N') = 'Y'" for x in attrs]
con.loop(
    """
WITH all_sales AS (
 SELECT ss_net_paid net_paid, cd_gender gender, p_channel_dmail,p_channel_email,p_channel_catalog,p_channel_tv,p_channel_radio,p_channel_press,p_channel_event,p_channel_demo
 FROM store_sales JOIN customer_demographics ON cd_demo_sk=ss_cdemo_sk LEFT JOIN promotion ON p_promo_sk=ss_promo_sk
 WHERE ss_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL
 SELECT cs_net_paid, cd_gender,p_channel_dmail,p_channel_email,p_channel_catalog,p_channel_tv,p_channel_radio,p_channel_press,p_channel_event,p_channel_demo
 FROM catalog_sales JOIN customer_demographics ON cd_demo_sk=cs_bill_cdemo_sk LEFT JOIN promotion ON p_promo_sk=cs_promo_sk
 WHERE cs_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL
 SELECT ws_net_paid, cd_gender,p_channel_dmail,p_channel_email,p_channel_catalog,p_channel_tv,p_channel_radio,p_channel_press,p_channel_event,p_channel_demo
 FROM web_sales JOIN customer_demographics ON cd_demo_sk=ws_bill_cdemo_sk LEFT JOIN promotion ON p_promo_sk=ws_promo_sk
 WHERE ws_net_paid IS NOT NULL AND cd_gender IN ('F','M')
), dist AS (
 SELECT CAST(({a}) AS INTEGER) a,CAST(({b}) AS INTEGER)b,CAST(({c}) AS INTEGER)c,
 100.0*SUM(net_paid) FILTER(WHERE gender='F')/SUM(SUM(net_paid) FILTER(WHERE gender='F')) OVER() f_pct,
 100.0*SUM(net_paid) FILTER(WHERE gender='M')/SUM(SUM(net_paid) FILTER(WHERE gender='M')) OVER() m_pct
 FROM all_sales GROUP BY a,b,c)
SELECT AVG(ABS(f_pct-m_pct)) avg_diff,MIN(LEAST(f_pct,m_pct)) min_gender_group_pct,COUNT(*) group_count FROM dist
""",
    a=exprs,
    b=exprs,
    c=exprs,
    where=lambda a, b, c: a != b and a != c and b != c,
    distinct=True,
    order_by=[("avg_diff", "desc")],
)
