import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="12GB",threads=4)
prefix=r"""
WITH volume_counts AS MATERIALIZED (
 SELECT i.i_manufact_id,COUNT(*) AS sales_count FROM store_sales ss JOIN item i ON ss.ss_item_sk=i.i_item_sk GROUP BY i.i_manufact_id),
manufacturer_volume AS MATERIALIZED (
 SELECT i_manufact_id,sales_count,PERCENT_RANK() OVER(ORDER BY sales_count) AS volume_percentile FROM volume_counts),
base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,mv.volume_percentile
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk
 JOIN manufacturer_volume mv ON i.i_manufact_id=mv.i_manufact_id)
"""
template=r"""
WITH e AS MATERIALIZED(SELECT g.grp,manufact_id,syear,cost FROM base CROSS JOIN LATERAL(VALUES('F'),(CASE WHEN {cond} THEN 'S' ELSE 'C' END))g(grp)),my AS MATERIALIZED(SELECT grp,manufact_id,syear,COUNT(*)cnt,SUM(cost)s1 FROM e GROUP BY grp,manufact_id,syear),tr AS MATERIALIZED(SELECT y1.grp,y1.syear year1,y2.syear year2,SUM(y1.s1)/SUM(y1.cnt)a1,SUM(y2.s1)/SUM(y2.cnt)a2,COUNT(DISTINCT y1.manufact_id)n FROM my y1 JOIN my y2 ON y1.grp=y2.grp AND y1.manufact_id=y2.manufact_id AND y2.syear=y1.syear+1 GROUP BY y1.grp,y1.syear,y2.syear),d AS(SELECT f.year1,f.a2-f.a1 d_f,f.n n_f,s.a2-s.a1 d_s,c.a2-c.a1 d_c FROM tr f LEFT JOIN tr s ON s.grp='S' AND s.year1=f.year1 AND s.year2=f.year2 LEFT JOIN tr c ON c.grp='C' AND c.year1=f.year1 AND c.year2=f.year2 WHERE f.grp='F'),sup AS(SELECT *,n_f>=.1*MAX(n_f)OVER()supported FROM d),spk AS(SELECT *,supported AND d_f=MAX(CASE WHEN supported THEN d_f END)OVER()is_spike FROM sup),a AS(SELECT MAX(d_f)FILTER(WHERE is_spike)df,MAX(d_s)FILTER(WHERE is_spike)ds,MAX(d_c)FILTER(WHERE is_spike)dc,AVG(d_f)FILTER(WHERE supported AND NOT is_spike)base FROM spk) SELECT (df-dc)/(df-base) explanatory_power,(ds-base)/(df-base) concentration,LEAST(explanatory_power/.7,concentration/3.5)pass_score FROM a
"""
conds=["volume_percentile<0.1","volume_percentile<0.2","volume_percentile<0.25","volume_percentile<0.3","volume_percentile<0.4","volume_percentile<0.5","volume_percentile>=0.5","volume_percentile>=0.75","volume_percentile>=0.9","volume_percentile BETWEEN 0.1 AND 0.3","volume_percentile BETWEEN 0.2 AND 0.4"]
con.loop(template,prefix=prefix,cond=conds,top_k=0.6,order_by=[("pass_score","desc")])
