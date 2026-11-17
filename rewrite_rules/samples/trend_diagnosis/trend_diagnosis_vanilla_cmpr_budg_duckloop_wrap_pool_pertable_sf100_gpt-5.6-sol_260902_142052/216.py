import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,
 i.i_category,c.c_preferred_cust_flag,c.c_birth_month,
 cd.cd_gender,cd.cd_marital_status,cd.cd_education_status,cd.cd_credit_rating,
 hd.hd_buy_potential,hd.hd_vehicle_count,s.s_market_id,d.d_moy,d.d_dow,t.t_am_pm,t.t_shift
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk
 LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk=cd.cd_demo_sk
 LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk=hd.hd_demo_sk
 LEFT JOIN store s ON ss.ss_store_sk=s.s_store_sk LEFT JOIN time_dim t ON ss.ss_sold_time_sk=t.t_time_sk)
"""
template=r"""
WITH g AS MATERIALIZED(SELECT {a1} v1,{a2} v2,manufact_id,syear,COUNT(*) cnt,SUM(cost) s1 FROM base GROUP BY v1,v2,manufact_id,syear),tt AS(SELECT y1.v1,y1.v2,y1.syear year1,SUM(y2.s1)/SUM(y2.cnt)-SUM(y1.s1)/SUM(y1.cnt) delta,SUM(y1.cnt)+SUM(y2.cnt) pair_rows,COUNT(DISTINCT y1.manufact_id) manufacturers FROM g y1 JOIN g y2 ON y1.v1 IS NOT DISTINCT FROM y2.v1 AND y1.v2 IS NOT DISTINCT FROM y2.v2 AND y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1 WHERE y1.v1 IS NOT NULL AND y1.v2 IS NOT NULL GROUP BY y1.v1,y1.v2,y1.syear),x AS(SELECT v1,v2,MAX(delta)FILTER(WHERE year1=2001) target_delta,AVG(delta)FILTER(WHERE year1<>2001) baseline_delta,MAX(pair_rows)FILTER(WHERE year1=2001) target_rows,MAX(manufacturers)FILTER(WHERE year1=2001) target_manufacturers FROM tt GROUP BY v1,v2) SELECT CAST(v1 AS VARCHAR) value1,CAST(v2 AS VARCHAR) value2,target_delta,baseline_delta,target_delta-baseline_delta anomaly,target_rows,target_manufacturers FROM x WHERE target_delta IS NOT NULL AND baseline_delta IS NOT NULL AND target_manufacturers>=20 ORDER BY target_delta DESC LIMIT 1
"""
attrs=["i_category","c_preferred_cust_flag","c_birth_month","cd_gender","cd_marital_status","cd_education_status","cd_credit_rating","hd_buy_potential","hd_vehicle_count","s_market_id","d_moy","d_dow","t_am_pm","t_shift"]
con.loop(template,prefix=prefix,a1=attrs,a2=attrs,where=lambda a1,a2:a1<a2,distinct=True,top_k=0.5,order_by=[("target_delta","desc")])
