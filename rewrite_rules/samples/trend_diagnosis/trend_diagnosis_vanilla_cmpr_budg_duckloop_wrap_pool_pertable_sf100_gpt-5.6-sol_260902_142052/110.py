import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,
 c.c_preferred_cust_flag,c.c_birth_month,c.c_birth_country,
 CAST(FLOOR(c.c_birth_year/10)*10 AS INTEGER) AS birth_decade,
 cd.cd_gender,cd.cd_marital_status,cd.cd_education_status,cd.cd_purchase_estimate,
 cd.cd_credit_rating,cd.cd_dep_count,cd.cd_dep_employed_count,cd.cd_dep_college_count,
 hd.hd_income_band_sk,hd.hd_buy_potential,hd.hd_dep_count,hd.hd_vehicle_count,
 ccd.cd_gender AS cur_gender,ccd.cd_marital_status AS cur_marital,
 ccd.cd_education_status AS cur_education,ccd.cd_purchase_estimate AS cur_purchase,
 ccd.cd_credit_rating AS cur_credit,ccd.cd_dep_count AS cur_dep,
 chd.hd_income_band_sk AS cur_income_band,chd.hd_buy_potential AS cur_buy,
 chd.hd_dep_count AS cur_hd_dep,chd.hd_vehicle_count AS cur_vehicle
 FROM store_sales ss
 JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk
 JOIN item i ON ss.ss_item_sk=i.i_item_sk
 LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk=cd.cd_demo_sk
 LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk=hd.hd_demo_sk
 LEFT JOIN customer_demographics ccd ON c.c_current_cdemo_sk=ccd.cd_demo_sk
 LEFT JOIN household_demographics chd ON c.c_current_hdemo_sk=chd.hd_demo_sk
)
"""
template=r"""
WITH g AS MATERIALIZED (
 SELECT {attr} val,manufact_id,syear,COUNT(*) cnt,SUM(cost) s1 FROM base GROUP BY val,manufact_id,syear
),t AS(
 SELECT y1.val,y1.syear year1,SUM(y2.s1)/SUM(y2.cnt)-SUM(y1.s1)/SUM(y1.cnt) delta,
 SUM(y1.cnt)+SUM(y2.cnt) pair_rows,COUNT(DISTINCT y1.manufact_id) manufacturers
 FROM g y1 JOIN g y2 ON y1.val IS NOT DISTINCT FROM y2.val AND y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1
 WHERE y1.val IS NOT NULL GROUP BY y1.val,y1.syear
),a AS(
 SELECT val,MAX(delta)FILTER(WHERE year1=2001) target_delta,AVG(delta)FILTER(WHERE year1<>2001) baseline_delta,
 MAX(pair_rows)FILTER(WHERE year1=2001) target_rows,MAX(manufacturers)FILTER(WHERE year1=2001) target_manufacturers
 FROM t GROUP BY val)
SELECT CAST(val AS VARCHAR) subgroup_value,target_delta,baseline_delta,target_delta-baseline_delta anomaly,target_rows,target_manufacturers
FROM a WHERE target_delta IS NOT NULL AND baseline_delta IS NOT NULL AND target_manufacturers>=20
ORDER BY anomaly DESC LIMIT 1
"""
attrs=["c_preferred_cust_flag","c_birth_month","c_birth_country","birth_decade","cd_gender","cd_marital_status","cd_education_status","cd_purchase_estimate","cd_credit_rating","cd_dep_count","cd_dep_employed_count","cd_dep_college_count","hd_income_band_sk","hd_buy_potential","hd_dep_count","hd_vehicle_count","cur_gender","cur_marital","cur_education","cur_purchase","cur_credit","cur_dep","cur_income_band","cur_buy","cur_hd_dep","cur_vehicle"]
con.loop(template,prefix=prefix,attr=attrs,top_k=0.2,order_by=[("anomaly","desc")])
