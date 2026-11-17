import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="12GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,
 cd.cd_gender,cd.cd_marital_status,cd.cd_education_status,cd.cd_purchase_estimate,cd.cd_credit_rating,cd.cd_dep_count,cd.cd_dep_employed_count,cd.cd_dep_college_count,
 hd.hd_income_band_sk,hd.hd_buy_potential,hd.hd_dep_count,hd.hd_vehicle_count,
 ca.ca_city,ca.ca_county,ca.ca_state,ca.ca_gmt_offset,ca.ca_location_type,
 s.s_hours,s.s_market_id,s.s_geography_class,s.s_division_id,s.s_company_id,s.s_city,s.s_state,s.s_tax_percentage,
 p.p_channel_dmail,p.p_channel_email,p.p_channel_tv,p.p_purpose,p.p_discount_active,
 t.t_hour,t.t_am_pm,t.t_shift,t.t_meal_time
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk
 LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk=cd.cd_demo_sk LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk=hd.hd_demo_sk
 LEFT JOIN customer_address ca ON ss.ss_addr_sk=ca.ca_address_sk LEFT JOIN store s ON ss.ss_store_sk=s.s_store_sk
 LEFT JOIN promotion p ON ss.ss_promo_sk=p.p_promo_sk LEFT JOIN time_dim t ON ss.ss_sold_time_sk=t.t_time_sk)
"""
template=r"""
WITH e AS MATERIALIZED(SELECT g.grp,manufact_id,syear,cost FROM base CROSS JOIN LATERAL(VALUES('F'),(CASE WHEN {cond} THEN 'S' ELSE 'C' END))g(grp)),my AS MATERIALIZED(SELECT grp,manufact_id,syear,COUNT(*)cnt,SUM(cost)s1 FROM e GROUP BY grp,manufact_id,syear),tr AS MATERIALIZED(SELECT y1.grp,y1.syear year1,y2.syear year2,SUM(y1.s1)/SUM(y1.cnt)a1,SUM(y2.s1)/SUM(y2.cnt)a2,COUNT(DISTINCT y1.manufact_id)n FROM my y1 JOIN my y2 ON y1.grp=y2.grp AND y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1 GROUP BY y1.grp,y1.syear,y2.syear),d AS(SELECT f.year1,f.a2-f.a1 d_f,f.n n_f,s.a2-s.a1 d_s,c.a2-c.a1 d_c FROM tr f LEFT JOIN tr s ON s.grp='S' AND s.year1=f.year1 AND s.year2=f.year2 LEFT JOIN tr c ON c.grp='C' AND c.year1=f.year1 AND c.year2=f.year2 WHERE f.grp='F'),sup AS(SELECT *,n_f>=.1*MAX(n_f)OVER()supported FROM d),spk AS(SELECT *,supported AND d_f=MAX(CASE WHEN supported THEN d_f END)OVER()is_spike FROM sup),a AS(SELECT MAX(d_f)FILTER(WHERE is_spike)df,MAX(d_s)FILTER(WHERE is_spike)ds,MAX(d_c)FILTER(WHERE is_spike)dc,AVG(d_f)FILTER(WHERE supported AND NOT is_spike)base FROM spk) SELECT (df-dc)/(df-base) explanatory_power,(ds-base)/(df-base) concentration,LEAST(explanatory_power/.7,concentration/3.5)pass_score FROM a
"""
cols=["cd_gender","cd_marital_status","cd_education_status","cd_purchase_estimate","cd_credit_rating","cd_dep_count","cd_dep_employed_count","cd_dep_college_count","hd_income_band_sk","hd_buy_potential","hd_dep_count","hd_vehicle_count","ca_city","ca_county","ca_state","ca_gmt_offset","ca_location_type","s_hours","s_market_id","s_geography_class","s_division_id","s_company_id","s_city","s_state","s_tax_percentage","p_channel_dmail","p_channel_email","p_channel_tv","p_purpose","p_discount_active","t_hour","t_am_pm","t_shift","t_meal_time"]
conds=[f"{col} IS NULL" for col in cols]
con.loop(template,prefix=prefix,cond=conds,top_k=0.5,order_by=[("pass_score","desc")])
