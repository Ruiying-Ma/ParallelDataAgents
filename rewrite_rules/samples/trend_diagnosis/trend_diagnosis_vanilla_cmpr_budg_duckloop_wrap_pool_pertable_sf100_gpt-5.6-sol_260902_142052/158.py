import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,
 i.i_category,i.i_class,i.i_units,
 cd.cd_gender,cd.cd_marital_status,cd.cd_education_status,cd.cd_credit_rating,
 hd.hd_income_band_sk,hd.hd_buy_potential,
 s.s_state,s.s_market_id,
 CAST(FLOOR(ss.ss_quantity/10)*10 AS INTEGER) AS quantity_band
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk
 LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk=cd.cd_demo_sk
 LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk=hd.hd_demo_sk
 LEFT JOIN store s ON ss.ss_store_sk=s.s_store_sk)
"""
template=r"""
WITH g AS MATERIALIZED(SELECT {attr1} val1,{attr2} val2,manufact_id,syear,COUNT(*) cnt,SUM(cost) s1 FROM base GROUP BY val1,val2,manufact_id,syear),
t AS(SELECT y1.val1,y1.val2,y1.syear year1,SUM(y2.s1)/SUM(y2.cnt)-SUM(y1.s1)/SUM(y1.cnt) delta,SUM(y1.cnt)+SUM(y2.cnt) pair_rows,COUNT(DISTINCT y1.manufact_id) manufacturers FROM g y1 JOIN g y2 ON y1.val1 IS NOT DISTINCT FROM y2.val1 AND y1.val2 IS NOT DISTINCT FROM y2.val2 AND y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1 WHERE y1.val1 IS NOT NULL AND y1.val2 IS NOT NULL GROUP BY y1.val1,y1.val2,y1.syear),
a AS(SELECT val1,val2,MAX(delta)FILTER(WHERE year1=2001) target_delta,AVG(delta)FILTER(WHERE year1<>2001) baseline_delta,MAX(pair_rows)FILTER(WHERE year1=2001) target_rows,MAX(manufacturers)FILTER(WHERE year1=2001) target_manufacturers FROM t GROUP BY val1,val2)
SELECT CAST(val1 AS VARCHAR) subgroup_value1,CAST(val2 AS VARCHAR) subgroup_value2,target_delta,baseline_delta,target_delta-baseline_delta anomaly,target_rows,target_manufacturers FROM a WHERE target_delta IS NOT NULL AND baseline_delta IS NOT NULL AND target_manufacturers>=4 ORDER BY target_delta DESC LIMIT 1
"""
attrs=["i_category","i_class","i_units","cd_gender","cd_marital_status","cd_education_status","cd_credit_rating","hd_income_band_sk","hd_buy_potential","s_state","s_market_id","quantity_band"]
con.loop(template,prefix=prefix,attr1=attrs,attr2=attrs,where=lambda attr1,attr2:attr1<attr2,distinct=True,top_k=0.5,order_by=[("target_delta","desc")])
