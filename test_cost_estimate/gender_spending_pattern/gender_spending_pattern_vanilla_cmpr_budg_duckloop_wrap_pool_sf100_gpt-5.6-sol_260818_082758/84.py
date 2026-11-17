import duckdb
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=8)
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
)
SELECT quantile_cont(item_current_price, .5) AS median_item_price FROM all_sales_raw
""")
