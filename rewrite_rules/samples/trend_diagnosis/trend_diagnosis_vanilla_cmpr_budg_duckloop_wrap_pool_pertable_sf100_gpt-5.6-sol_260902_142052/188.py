import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,
 i.i_wholesale_cost,i.i_current_price
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk)
"""
template=r"""
WITH g AS MATERIALIZED(SELECT manufact_id,syear,COUNT(*) cnt,SUM(cost) s1 FROM base WHERE {cond} GROUP BY manufact_id,syear),t AS(SELECT y1.syear year1,SUM(y2.s1)/SUM(y2.cnt)-SUM(y1.s1)/SUM(y1.cnt) delta,SUM(y1.cnt)+SUM(y2.cnt) pair_rows,COUNT(DISTINCT y1.manufact_id) manufacturers FROM g y1 JOIN g y2 ON y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1 GROUP BY y1.syear),a AS(SELECT MAX(delta)FILTER(WHERE year1=2001) target_delta,AVG(delta)FILTER(WHERE year1<>2001) baseline_delta,MAX(pair_rows)FILTER(WHERE year1=2001) target_rows,MAX(manufacturers)FILTER(WHERE year1=2001) target_manufacturers FROM t) SELECT target_delta,baseline_delta,target_delta-baseline_delta anomaly,target_rows,target_manufacturers FROM a
"""
conds=["i_wholesale_cost < 20","i_wholesale_cost < 30","i_wholesale_cost < 40","i_wholesale_cost < 50","i_wholesale_cost >= 50","i_wholesale_cost >= 60","i_wholesale_cost BETWEEN 0 AND 9.99","i_wholesale_cost BETWEEN 10 AND 19.99","i_wholesale_cost BETWEEN 20 AND 29.99","i_wholesale_cost BETWEEN 30 AND 39.99","i_wholesale_cost BETWEEN 40 AND 49.99","i_wholesale_cost BETWEEN 50 AND 59.99","i_wholesale_cost BETWEEN 60 AND 69.99","i_wholesale_cost BETWEEN 70 AND 79.99","i_wholesale_cost BETWEEN 80 AND 89.99","i_wholesale_cost >= 90"]
con.loop(template,prefix=prefix,cond=conds,top_k=0.5,order_by=[("target_delta","desc")])
