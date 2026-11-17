import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,
 p.p_response_target,p.p_channel_dmail,p.p_channel_email,p.p_channel_catalog,p.p_channel_tv,
 p.p_channel_radio,p.p_channel_press,p.p_channel_event,p.p_channel_demo,p.p_purpose,p.p_discount_active,
 CASE WHEN ss.ss_promo_sk IS NULL THEN 'N' ELSE 'Y' END AS has_promotion
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk
 LEFT JOIN promotion p ON ss.ss_promo_sk=p.p_promo_sk)
"""
template=r"""
WITH g AS MATERIALIZED(SELECT {attr} val,manufact_id,syear,COUNT(*) cnt,SUM(cost) s1 FROM base GROUP BY val,manufact_id,syear),
t AS(SELECT y1.val,y1.syear year1,SUM(y2.s1)/SUM(y2.cnt)-SUM(y1.s1)/SUM(y1.cnt) delta,SUM(y1.cnt)+SUM(y2.cnt) pair_rows,COUNT(DISTINCT y1.manufact_id) manufacturers FROM g y1 JOIN g y2 ON y1.val IS NOT DISTINCT FROM y2.val AND y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1 WHERE y1.val IS NOT NULL GROUP BY y1.val,y1.syear),
a AS(SELECT val,MAX(delta)FILTER(WHERE year1=2001) target_delta,AVG(delta)FILTER(WHERE year1<>2001) baseline_delta,MAX(pair_rows)FILTER(WHERE year1=2001) target_rows,MAX(manufacturers)FILTER(WHERE year1=2001) target_manufacturers FROM t GROUP BY val)
SELECT CAST(val AS VARCHAR) subgroup_value,target_delta,baseline_delta,target_delta-baseline_delta anomaly,target_rows,target_manufacturers FROM a WHERE target_delta IS NOT NULL AND baseline_delta IS NOT NULL AND target_manufacturers>=20 ORDER BY anomaly DESC LIMIT 1
"""
attrs=["p_response_target","p_channel_dmail","p_channel_email","p_channel_catalog","p_channel_tv","p_channel_radio","p_channel_press","p_channel_event","p_channel_demo","p_purpose","p_discount_active","has_promotion"]
con.loop(template,prefix=prefix,attr=attrs,top_k=0.25,order_by=[("anomaly","desc")])
