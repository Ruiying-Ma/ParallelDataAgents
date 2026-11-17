import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="12GB",threads=4)
prefix=r"""
WITH manufacturer_catalog AS MATERIALIZED (
 SELECT i_manufact_id,COUNT(DISTINCT i_item_id) AS product_count FROM item GROUP BY i_manufact_id),
base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,mc.product_count
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk
 JOIN manufacturer_catalog mc ON i.i_manufact_id=mc.i_manufact_id)
"""
template=r"""
WITH e AS MATERIALIZED(SELECT g.grp,manufact_id,syear,cost FROM base CROSS JOIN LATERAL(VALUES('F'),(CASE WHEN {cond} THEN 'S' ELSE 'C' END))g(grp)),my AS MATERIALIZED(SELECT grp,manufact_id,syear,COUNT(*)cnt,SUM(cost)s1 FROM e GROUP BY grp,manufact_id,syear),tr AS MATERIALIZED(SELECT y1.grp,y1.syear year1,y2.syear year2,SUM(y1.s1)/SUM(y1.cnt)a1,SUM(y2.s1)/SUM(y2.cnt)a2,COUNT(DISTINCT y1.manufact_id)n FROM my y1 JOIN my y2 ON y1.grp=y2.grp AND y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1 GROUP BY y1.grp,y1.syear,y2.syear),d AS(SELECT f.year1,f.a2-f.a1 d_f,f.n n_f,s.a2-s.a1 d_s,c.a2-c.a1 d_c FROM tr f LEFT JOIN tr s ON s.grp='S' AND s.year1=f.year1 AND s.year2=f.year2 LEFT JOIN tr c ON c.grp='C' AND c.year1=f.year1 AND c.year2=f.year2 WHERE f.grp='F'),sup AS(SELECT *,n_f>=.1*MAX(n_f)OVER()supported FROM d),spk AS(SELECT *,supported AND d_f=MAX(CASE WHEN supported THEN d_f END)OVER()is_spike FROM sup),a AS(SELECT MAX(d_f)FILTER(WHERE is_spike)df,MAX(d_s)FILTER(WHERE is_spike)ds,MAX(d_c)FILTER(WHERE is_spike)dc,AVG(d_f)FILTER(WHERE supported AND NOT is_spike)base FROM spk) SELECT (df-dc)/(df-base) explanatory_power,(ds-base)/(df-base) concentration,LEAST(explanatory_power/.7,concentration/3.5)pass_score FROM a
"""
conds=["product_count<=5","product_count<=10","product_count<=20","product_count<=30","product_count<=40","product_count<=50","product_count<=75","product_count<=100","product_count>100","product_count BETWEEN 1 AND 10","product_count BETWEEN 11 AND 25","product_count BETWEEN 26 AND 50","product_count BETWEEN 51 AND 100"]
con.loop(template,prefix=prefix,cond=conds,top_k=0.6,order_by=[("pass_score","desc")])
