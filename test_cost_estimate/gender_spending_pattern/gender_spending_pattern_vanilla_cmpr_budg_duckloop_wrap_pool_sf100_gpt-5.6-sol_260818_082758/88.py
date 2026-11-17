import duckdb
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="10GB", threads=8)
con.execute("""
WITH all_sales_raw AS MATERIALIZED (
 SELECT cd.cd_gender gender, ss.ss_net_paid net_paid, 1 is_store, i.i_current_price item_current_price
 FROM store_sales ss JOIN customer_demographics cd ON cd.cd_demo_sk=ss.ss_cdemo_sk JOIN item i ON i.i_item_sk=ss.ss_item_sk
 UNION ALL
 SELECT cd.cd_gender, cs.cs_net_paid, 0, i.i_current_price
 FROM catalog_sales cs JOIN customer_demographics cd ON cd.cd_demo_sk=cs.cs_bill_cdemo_sk JOIN item i ON i.i_item_sk=cs.cs_item_sk
 UNION ALL
 SELECT cd.cd_gender, ws.ws_net_paid, 0, i.i_current_price
 FROM web_sales ws JOIN customer_demographics cd ON cd.cd_demo_sk=ws.ws_bill_cdemo_sk JOIN item i ON i.i_item_sk=ws.ws_item_sk
), cutoff AS (SELECT quantile_cont(item_current_price,.5) median_item_price FROM all_sales_raw),
all_sales AS (SELECT gender,net_paid,is_store,CAST(item_current_price>=median_item_price AS INTEGER) is_high_price FROM all_sales_raw CROSS JOIN cutoff WHERE gender IN ('F','M') AND net_paid IS NOT NULL AND item_current_price IS NOT NULL),
dist AS (
 SELECT is_store,is_high_price,
 100.0*SUM(net_paid) FILTER(WHERE gender='F')/(SELECT SUM(net_paid) FROM all_sales WHERE gender='F') f_pct,
 100.0*SUM(net_paid) FILTER(WHERE gender='M')/(SELECT SUM(net_paid) FROM all_sales WHERE gender='M') m_pct
 FROM all_sales GROUP BY 1,2
)
SELECT AVG(ABS(f_pct-m_pct)) avg_diff FROM dist
""")
