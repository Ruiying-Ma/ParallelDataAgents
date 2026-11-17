import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,
 CAST(FLOOR(ss.ss_quantity/10)*10 AS INTEGER) AS quantity_band,
 CAST(FLOOR(ss.ss_sales_price/10)*10 AS INTEGER) AS sales_price_band,
 CAST(FLOOR(ss.ss_list_price/10)*10 AS INTEGER) AS list_price_band,
 CASE WHEN ss.ss_coupon_amt>0 THEN 'Y' ELSE 'N' END AS has_coupon,
 CASE WHEN ss.ss_ext_discount_amt>0 THEN 'Y' ELSE 'N' END AS has_discount,
 CASE WHEN ss.ss_net_profit<0 THEN 'loss' ELSE 'profit' END AS profit_status,
 CASE WHEN ss.ss_sales_price < ss.ss_wholesale_cost THEN 'below_cost' ELSE 'at_or_above_cost' END AS price_vs_cost,
 CASE WHEN ss.ss_promo_sk IS NULL THEN 'N' ELSE 'Y' END AS has_promotion
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk)
"""
template=r"""
WITH g AS MATERIALIZED(SELECT {attr} val,manufact_id,syear,COUNT(*) cnt,SUM(cost) s1 FROM base GROUP BY val,manufact_id,syear),
t AS(SELECT y1.val,y1.syear year1,SUM(y2.s1)/SUM(y2.cnt)-SUM(y1.s1)/SUM(y1.cnt) delta,SUM(y1.cnt)+SUM(y2.cnt) pair_rows,COUNT(DISTINCT y1.manufact_id) manufacturers FROM g y1 JOIN g y2 ON y1.val IS NOT DISTINCT FROM y2.val AND y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1 WHERE y1.val IS NOT NULL GROUP BY y1.val,y1.syear),
a AS(SELECT val,MAX(delta)FILTER(WHERE year1=2001) target_delta,AVG(delta)FILTER(WHERE year1<>2001) baseline_delta,MAX(pair_rows)FILTER(WHERE year1=2001) target_rows,MAX(manufacturers)FILTER(WHERE year1=2001) target_manufacturers FROM t GROUP BY val)
SELECT CAST(val AS VARCHAR) subgroup_value,target_delta,baseline_delta,target_delta-baseline_delta anomaly,target_rows,target_manufacturers FROM a WHERE target_delta IS NOT NULL AND baseline_delta IS NOT NULL AND target_manufacturers>=20 ORDER BY target_delta DESC LIMIT 1
"""
attrs=["quantity_band","sales_price_band","list_price_band","has_coupon","has_discount","profit_status","price_vs_cost","has_promotion"]
con.loop(template,prefix=prefix,attr=attrs,top_k=0.5,order_by=[("target_delta","desc")])
