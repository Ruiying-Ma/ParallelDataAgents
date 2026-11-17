import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,
 ss.ss_cdemo_sk,ss.ss_hdemo_sk,ss.ss_addr_sk,ss.ss_store_sk,ss.ss_promo_sk,ss.ss_sold_time_sk,
 c.c_current_cdemo_sk,c.c_current_hdemo_sk,c.c_current_addr_sk,c.c_birth_year,c.c_birth_country,c.c_preferred_cust_flag,
 i.i_brand,i.i_class,i.i_category,i.i_size,i.i_color,i.i_units,i.i_container,i.i_manager_id
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk)
"""
template=r"""
WITH g AS MATERIALIZED(SELECT manufact_id,syear,COUNT(*)cnt,SUM(cost)s1 FROM base WHERE {cond} GROUP BY manufact_id,syear),t AS(SELECT y1.syear year1,SUM(y2.s1)/SUM(y2.cnt)-SUM(y1.s1)/SUM(y1.cnt) delta,SUM(y1.cnt)+SUM(y2.cnt) pair_rows,COUNT(DISTINCT y1.manufact_id) manufacturers FROM g y1 JOIN g y2 ON y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1 GROUP BY y1.syear),a AS(SELECT MAX(delta)FILTER(WHERE year1=2001) target_delta,AVG(delta)FILTER(WHERE year1<>2001) baseline_delta,MAX(pair_rows)FILTER(WHERE year1=2001) target_rows,MAX(manufacturers)FILTER(WHERE year1=2001) target_manufacturers FROM t) SELECT target_delta,baseline_delta,target_delta-baseline_delta anomaly,target_rows,target_manufacturers FROM a
"""
conds=["ss_cdemo_sk IS NULL","ss_hdemo_sk IS NULL","ss_addr_sk IS NULL","ss_store_sk IS NULL","ss_promo_sk IS NULL","ss_sold_time_sk IS NULL","c_current_cdemo_sk IS NULL","c_current_hdemo_sk IS NULL","c_current_addr_sk IS NULL","c_birth_year IS NULL","c_birth_country IS NULL","c_preferred_cust_flag IS NULL","i_brand IS NULL","i_class IS NULL","i_category IS NULL","i_size IS NULL","i_color IS NULL","i_units IS NULL","i_container IS NULL","i_manager_id IS NULL"]
con.loop(template,prefix=prefix,cond=conds,top_k=0.4,order_by=[("target_delta","desc")])
