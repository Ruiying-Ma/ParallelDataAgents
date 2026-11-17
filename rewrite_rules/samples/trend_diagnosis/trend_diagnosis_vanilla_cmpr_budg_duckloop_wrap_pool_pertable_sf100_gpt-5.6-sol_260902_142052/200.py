import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT d.d_year AS syear,ss.ss_wholesale_cost-i.i_wholesale_cost AS diff,
 i.i_brand,i.i_class,i.i_category,i.i_size,i.i_color,i.i_units,i.i_container,i.i_manager_id
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk
 WHERE d.d_year IN (2001,2002))
"""
template=r"""
WITH a AS(
 SELECT {attr} val,
 COUNT(*) FILTER(WHERE syear=2001) n1,COUNT(*) FILTER(WHERE syear=2002) n2,
 AVG((diff>=40)::INTEGER) FILTER(WHERE syear=2001) r1,
 AVG((diff>=40)::INTEGER) FILTER(WHERE syear=2002) r2
 FROM base WHERE {attr} IS NOT NULL GROUP BY val)
SELECT CAST(val AS VARCHAR) subgroup_value,n1,n2,r1,r2,r2-r1 rate_lift
FROM a WHERE n1>=5 AND n2>=5 ORDER BY rate_lift DESC LIMIT 1
"""
con.loop(template,prefix=prefix,attr=["i_brand","i_class","i_category","i_size","i_color","i_units","i_container","i_manager_id"],top_k=0.5,order_by=[("rate_lift","desc")])
