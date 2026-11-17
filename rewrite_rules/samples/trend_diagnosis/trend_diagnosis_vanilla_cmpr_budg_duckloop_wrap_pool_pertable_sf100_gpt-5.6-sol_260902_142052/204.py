import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT d.d_year AS syear,ss.ss_wholesale_cost-i.i_wholesale_cost AS diff,
 c.c_preferred_cust_flag,c.c_birth_month,CAST(FLOOR(c.c_birth_year/10)*10 AS INTEGER) birth_decade,
 cd.cd_gender,cd.cd_marital_status,cd.cd_education_status,cd.cd_purchase_estimate,cd.cd_credit_rating,cd.cd_dep_count,cd.cd_dep_employed_count,cd.cd_dep_college_count,
 hd.hd_income_band_sk,hd.hd_buy_potential,hd.hd_dep_count,hd.hd_vehicle_count,
 ca.ca_state,ca.ca_gmt_offset,ca.ca_location_type
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk
 LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk=cd.cd_demo_sk
 LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk=hd.hd_demo_sk
 LEFT JOIN customer_address ca ON ss.ss_addr_sk=ca.ca_address_sk
 WHERE d.d_year IN (2001,2002))
"""
template=r"""
WITH a AS(SELECT {attr} val,COUNT(*)FILTER(WHERE syear=2001)n1,COUNT(*)FILTER(WHERE syear=2002)n2,AVG((diff>=40)::INTEGER)FILTER(WHERE syear=2001)r1,AVG((diff>=40)::INTEGER)FILTER(WHERE syear=2002)r2 FROM base WHERE {attr} IS NOT NULL GROUP BY val)
SELECT CAST(val AS VARCHAR) subgroup_value,n1,n2,r1,r2,r2-r1 rate_lift FROM a WHERE n1>=20 AND n2>=20 ORDER BY rate_lift DESC LIMIT 1
"""
attrs=["c_preferred_cust_flag","c_birth_month","birth_decade","cd_gender","cd_marital_status","cd_education_status","cd_purchase_estimate","cd_credit_rating","cd_dep_count","cd_dep_employed_count","cd_dep_college_count","hd_income_band_sk","hd_buy_potential","hd_dep_count","hd_vehicle_count","ca_state","ca_gmt_offset","ca_location_type"]
con.loop(template,prefix=prefix,attr=attrs,top_k=0.5,order_by=[("rate_lift","desc")])
