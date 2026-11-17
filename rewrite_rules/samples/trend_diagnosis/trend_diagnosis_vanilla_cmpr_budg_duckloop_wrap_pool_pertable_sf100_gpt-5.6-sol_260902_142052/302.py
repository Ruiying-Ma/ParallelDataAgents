import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="12GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,
 i.i_current_price,c.c_birth_year,cd.cd_purchase_estimate,cd.cd_dep_count,cd.cd_dep_employed_count,cd.cd_dep_college_count,
 hd.hd_income_band_sk,hd.hd_dep_count,hd.hd_vehicle_count,ss.ss_quantity,ss.ss_list_price,ss.ss_sales_price,d.d_dom,d.d_moy,t.t_hour,t.t_minute
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk
 LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk=cd.cd_demo_sk LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk=hd.hd_demo_sk LEFT JOIN time_dim t ON ss.ss_sold_time_sk=t.t_time_sk)
"""
template=r"""
WITH e AS MATERIALIZED(SELECT g.grp,manufact_id,syear,cost FROM base CROSS JOIN LATERAL(VALUES('F'),(CASE WHEN {cond} THEN 'S' ELSE 'C' END))g(grp)),my AS MATERIALIZED(SELECT grp,manufact_id,syear,COUNT(*)cnt,SUM(cost)s1 FROM e GROUP BY grp,manufact_id,syear),tr AS MATERIALIZED(SELECT y1.grp,y1.syear year1,y2.syear year2,SUM(y1.s1)/SUM(y1.cnt)a1,SUM(y2.s1)/SUM(y2.cnt)a2,COUNT(DISTINCT y1.manufact_id)n FROM my y1 JOIN my y2 ON y1.grp=y2.grp AND y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1 GROUP BY y1.grp,y1.syear,y2.syear),d AS(SELECT f.year1,f.a2-f.a1 d_f,f.n n_f,s.a2-s.a1 d_s,c.a2-c.a1 d_c FROM tr f LEFT JOIN tr s ON s.grp='S' AND s.year1=f.year1 AND s.year2=f.year2 LEFT JOIN tr c ON c.grp='C' AND c.year1=f.year1 AND c.year2=f.year2 WHERE f.grp='F'),sup AS(SELECT *,n_f>=.1*MAX(n_f)OVER()supported FROM d),spk AS(SELECT *,supported AND d_f=MAX(CASE WHEN supported THEN d_f END)OVER()is_spike FROM sup),a AS(SELECT MAX(d_f)FILTER(WHERE is_spike)df,MAX(d_s)FILTER(WHERE is_spike)ds,MAX(d_c)FILTER(WHERE is_spike)dc,AVG(d_f)FILTER(WHERE supported AND NOT is_spike)base FROM spk) SELECT (df-dc)/(df-base) explanatory_power,(ds-base)/(df-base) concentration,LEAST(explanatory_power/.7,concentration/3.5)pass_score FROM a
"""
conds=["c_birth_year<1940","c_birth_year<1950","c_birth_year<1960","c_birth_year>=1960","c_birth_year>=1970","cd_purchase_estimate<=3000","cd_purchase_estimate<=5000","cd_purchase_estimate>=6000","cd_purchase_estimate>=8000","cd_dep_count>=3","cd_dep_count>=5","cd_dep_employed_count>=3","cd_dep_college_count>=3","hd_income_band_sk<=5","hd_income_band_sk<=10","hd_income_band_sk>=11","hd_income_band_sk>=16","hd_dep_count>=3","hd_dep_count>=5","hd_vehicle_count>=2","hd_vehicle_count>=3","ss_quantity<=10","ss_quantity<=20","ss_quantity<=40","ss_quantity>=60","ss_quantity>=80","ss_list_price<50","ss_list_price<100","ss_list_price>=100","ss_list_price>=150","ss_sales_price<25","ss_sales_price<50","ss_sales_price>=50","ss_sales_price>=100","d_dom<=5","d_dom>=26","d_moy<=3","d_moy>=10","t_hour<6","t_hour<12","t_hour>=12","t_hour>=18","t_minute<15","t_minute>=45","i_current_price<25","i_current_price<50","i_current_price>=50"]
con.loop(template,prefix=prefix,cond=conds,top_k=0.4,order_by=[("pass_score","desc")])
