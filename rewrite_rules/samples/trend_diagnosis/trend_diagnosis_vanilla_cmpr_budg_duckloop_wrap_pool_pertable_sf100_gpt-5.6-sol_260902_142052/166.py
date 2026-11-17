import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,
 i.i_current_price,i.i_wholesale_cost,c.c_birth_year,
 cd.cd_purchase_estimate,cd.cd_dep_count,cd.cd_dep_employed_count,cd.cd_dep_college_count,
 hd.hd_income_band_sk,hd.hd_dep_count,hd.hd_vehicle_count,
 ss.ss_quantity,ss.ss_list_price,ss.ss_sales_price
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk
 LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk=cd.cd_demo_sk
 LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk=hd.hd_demo_sk)
"""
template=r"""
WITH g AS MATERIALIZED(SELECT manufact_id,syear,COUNT(*) cnt,SUM(cost) s1 FROM base WHERE {cond} GROUP BY manufact_id,syear),
t AS(SELECT y1.syear year1,SUM(y2.s1)/SUM(y2.cnt)-SUM(y1.s1)/SUM(y1.cnt) delta,SUM(y1.cnt)+SUM(y2.cnt) pair_rows,COUNT(DISTINCT y1.manufact_id) manufacturers FROM g y1 JOIN g y2 ON y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1 GROUP BY y1.syear),
a AS(SELECT MAX(delta)FILTER(WHERE year1=2001) target_delta,AVG(delta)FILTER(WHERE year1<>2001) baseline_delta,MAX(pair_rows)FILTER(WHERE year1=2001) target_rows,MAX(manufacturers)FILTER(WHERE year1=2001) target_manufacturers FROM t)
SELECT target_delta,baseline_delta,target_delta-baseline_delta anomaly,target_rows,target_manufacturers FROM a
"""
conds=[
 "i_current_price < 25","i_current_price < 50","i_current_price < 75","i_current_price >= 75","i_current_price >= 100",
 "c_birth_year < 1940","c_birth_year < 1950","c_birth_year < 1960","c_birth_year >= 1960","c_birth_year >= 1970",
 "cd_purchase_estimate <= 3000","cd_purchase_estimate <= 5000","cd_purchase_estimate >= 6000","cd_purchase_estimate >= 8000",
 "cd_dep_count >= 3","cd_dep_count >= 5","cd_dep_employed_count >= 3","cd_dep_college_count >= 3",
 "hd_income_band_sk <= 5","hd_income_band_sk <= 10","hd_income_band_sk >= 11","hd_income_band_sk >= 16",
 "hd_dep_count >= 3","hd_dep_count >= 5","hd_vehicle_count >= 2","hd_vehicle_count >= 3",
 "ss_quantity <= 20","ss_quantity <= 40","ss_quantity >= 60","ss_quantity >= 80",
 "ss_list_price < 50","ss_list_price < 100","ss_list_price >= 100","ss_list_price >= 150",
 "ss_sales_price < 25","ss_sales_price < 50","ss_sales_price >= 50","ss_sales_price >= 100"
]
con.loop(template,prefix=prefix,cond=conds,top_k=0.3,order_by=[("target_delta","desc")])
