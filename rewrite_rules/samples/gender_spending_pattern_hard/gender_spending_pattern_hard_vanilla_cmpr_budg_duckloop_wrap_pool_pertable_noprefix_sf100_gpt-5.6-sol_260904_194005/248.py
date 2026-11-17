import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)
a = [
    "store_emp>=253",
    "store_floor>=7308459",
    "store_tax>=.06",
    "cc_emp>=38638",
    "cc_sq>=14256111",
    "cc_tax>=.07",
    "cc_class='large'",
    "warehouse_sq>=641854",
    "warehouse_state IN ('MI','MO','OH','SD')",
    "web_tax>=.07",
    "channel='store'",
    "channel='web'",
]
con.loop(
    """
WITH all_sales AS(
SELECT ss_net_paid net_paid,cd_gender gender,'store' channel,s_number_employees store_emp,s_floor_space store_floor,s_tax_percentage store_tax,NULL::INTEGER cc_emp,NULL::INTEGER cc_sq,NULL::DECIMAL(5,2)cc_tax,NULL::VARCHAR cc_class,NULL::INTEGER warehouse_sq,NULL::VARCHAR warehouse_state,NULL::DECIMAL(5,2)web_tax FROM store_sales JOIN customer_demographics ON cd_demo_sk=ss_cdemo_sk LEFT JOIN store ON s_store_sk=ss_store_sk WHERE ss_net_paid IS NOT NULL AND cd_gender IN('F','M')
UNION ALL SELECT cs_net_paid,cd_gender,'catalog',NULL,NULL,NULL,cc_employees,cc_sq_ft,cc_tax_percentage,cc_class,w_warehouse_sq_ft,w_state,NULL FROM catalog_sales JOIN customer_demographics ON cd_demo_sk=cs_bill_cdemo_sk LEFT JOIN call_center ON cc_call_center_sk=cs_call_center_sk LEFT JOIN warehouse ON w_warehouse_sk=cs_warehouse_sk WHERE cs_net_paid IS NOT NULL AND cd_gender IN('F','M')
UNION ALL SELECT ws_net_paid,cd_gender,'web',NULL,NULL,NULL,NULL,NULL,NULL,NULL,w_warehouse_sq_ft,w_state,web_tax_percentage FROM web_sales JOIN customer_demographics ON cd_demo_sk=ws_bill_cdemo_sk LEFT JOIN warehouse ON w_warehouse_sk=ws_warehouse_sk LEFT JOIN web_site ON web_site_sk=ws_web_site_sk WHERE ws_net_paid IS NOT NULL AND cd_gender IN('F','M')),
dist AS(SELECT CAST(COALESCE(({x}),FALSE)AS INT)x,CAST(COALESCE(({y}),FALSE)AS INT)y,CAST(COALESCE(({z}),FALSE)AS INT)z,100.0*SUM(net_paid)FILTER(WHERE gender='F')/SUM(SUM(net_paid)FILTER(WHERE gender='F'))OVER()f,100.0*SUM(net_paid)FILTER(WHERE gender='M')/SUM(SUM(net_paid)FILTER(WHERE gender='M'))OVER()m FROM all_sales GROUP BY x,y,z)
SELECT AVG(ABS(f-m))avg_diff,MIN(LEAST(f,m))min_gender_group_pct,COUNT(*)group_count FROM dist
""",
    x=a,
    y=a,
    z=a,
    where=lambda x, y, z: x != y and x != z and y != z,
    distinct=True,
    top_k=0.02,
    order_by=[("avg_diff", "desc")],
)
