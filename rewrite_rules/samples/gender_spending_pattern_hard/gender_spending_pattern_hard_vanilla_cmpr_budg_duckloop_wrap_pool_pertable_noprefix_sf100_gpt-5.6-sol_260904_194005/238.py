import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)
attrs = [
    "store_employees>=253",
    "store_floor>=7308459",
    "store_tax>=0.06",
    "catalog_type='monthly'",
    "catalog_type='quarterly'",
    "web_type='order'",
    "web_type='ad'",
    "web_type IN ('order','feedback','welcome')",
    "web_autogen='Y'",
    "web_chars>=3108",
    "web_links>=13",
    "web_images>=4",
    "web_ads>=2",
    "channel='store'",
    "channel='web'",
]
con.loop(
    """
WITH all_sales AS (
 SELECT ss_net_paid net_paid,cd_gender gender,'store' channel,s_number_employees store_employees,s_floor_space store_floor,s_tax_percentage store_tax,NULL::VARCHAR catalog_type,NULL::VARCHAR web_type,NULL::VARCHAR web_autogen,NULL::INTEGER web_chars,NULL::INTEGER web_links,NULL::INTEGER web_images,NULL::INTEGER web_ads
 FROM store_sales JOIN customer_demographics ON cd_demo_sk=ss_cdemo_sk LEFT JOIN store ON s_store_sk=ss_store_sk WHERE ss_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL
 SELECT cs_net_paid,cd_gender,'catalog',NULL,NULL,NULL,cp_type,NULL,NULL,NULL,NULL,NULL,NULL FROM catalog_sales JOIN customer_demographics ON cd_demo_sk=cs_bill_cdemo_sk LEFT JOIN catalog_page ON cp_catalog_page_sk=cs_catalog_page_sk WHERE cs_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL
 SELECT ws_net_paid,cd_gender,'web',NULL,NULL,NULL,NULL,wp_type,wp_autogen_flag,wp_char_count,wp_link_count,wp_image_count,wp_max_ad_count FROM web_sales JOIN customer_demographics ON cd_demo_sk=ws_bill_cdemo_sk LEFT JOIN web_page ON wp_web_page_sk=ws_web_page_sk WHERE ws_net_paid IS NOT NULL AND cd_gender IN ('F','M')
),dist AS(SELECT CAST(COALESCE(({a}),FALSE)AS INTEGER)a,CAST(COALESCE(({b}),FALSE)AS INTEGER)b,CAST(COALESCE(({c}),FALSE)AS INTEGER)c,100.0*SUM(net_paid)FILTER(WHERE gender='F')/SUM(SUM(net_paid)FILTER(WHERE gender='F'))OVER()f_pct,100.0*SUM(net_paid)FILTER(WHERE gender='M')/SUM(SUM(net_paid)FILTER(WHERE gender='M'))OVER()m_pct FROM all_sales GROUP BY a,b,c)
SELECT AVG(ABS(f_pct-m_pct))avg_diff,MIN(LEAST(f_pct,m_pct))min_gender_group_pct,COUNT(*)group_count FROM dist
""",
    a=attrs,
    b=attrs,
    c=attrs,
    where=lambda a, b, c: a != b and a != c and b != c,
    distinct=True,
    top_k=0.02,
    order_by=[("avg_diff", "desc")],
)
