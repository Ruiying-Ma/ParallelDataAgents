import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,
 i.i_category,i.i_class,cd.cd_education_status,cd.cd_marital_status,
 hd.hd_buy_potential,hd.hd_income_band_sk,ca.ca_state,
 cca.ca_state AS cur_state,s.s_state AS store_state,d.d_moy,t.t_shift
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk
 LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk=cd.cd_demo_sk
 LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk=hd.hd_demo_sk
 LEFT JOIN customer_address ca ON ss.ss_addr_sk=ca.ca_address_sk
 LEFT JOIN customer_address cca ON c.c_current_addr_sk=cca.ca_address_sk
 LEFT JOIN store s ON ss.ss_store_sk=s.s_store_sk
 LEFT JOIN time_dim t ON ss.ss_sold_time_sk=t.t_time_sk)
"""
template=r"""
WITH g AS MATERIALIZED(SELECT {attr1} val1,{attr2} val2,manufact_id,syear,COUNT(*) cnt,SUM(cost) s1 FROM base GROUP BY val1,val2,manufact_id,syear),
tt AS(SELECT y1.val1,y1.val2,y1.syear year1,SUM(y2.s1)/SUM(y2.cnt)-SUM(y1.s1)/SUM(y1.cnt) delta,SUM(y1.cnt)+SUM(y2.cnt) pair_rows,COUNT(DISTINCT y1.manufact_id) manufacturers FROM g y1 JOIN g y2 ON y1.val1 IS NOT DISTINCT FROM y2.val1 AND y1.val2 IS NOT DISTINCT FROM y2.val2 AND y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1 WHERE y1.val1 IS NOT NULL AND y1.val2 IS NOT NULL GROUP BY y1.val1,y1.val2,y1.syear),
a AS(SELECT val1,val2,MAX(delta)FILTER(WHERE year1=2001) target_delta,AVG(delta)FILTER(WHERE year1<>2001) baseline_delta,MAX(pair_rows)FILTER(WHERE year1=2001) target_rows,MAX(manufacturers)FILTER(WHERE year1=2001) target_manufacturers FROM tt GROUP BY val1,val2)
SELECT CAST(val1 AS VARCHAR) subgroup_value1,CAST(val2 AS VARCHAR) subgroup_value2,target_delta,baseline_delta,target_delta-baseline_delta anomaly,target_rows,target_manufacturers FROM a WHERE target_delta IS NOT NULL AND baseline_delta IS NOT NULL AND target_manufacturers>=4 ORDER BY target_delta DESC LIMIT 1
"""
attrs=["i_category","i_class","cd_education_status","cd_marital_status","hd_buy_potential","hd_income_band_sk","ca_state","cur_state","store_state","d_moy","t_shift"]
con.loop(template,prefix=prefix,attr1=attrs,attr2=attrs,where=lambda attr1,attr2:attr1<attr2,distinct=True,top_k=0.5,order_by=[("target_delta","desc")])
