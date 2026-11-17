import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="10GB", threads=4)
prefix = r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id manufact_id,d.d_year syear,ss.ss_wholesale_cost cost,
        CAST(ROUND(ss.ss_list_price*100) AS BIGINT)%100 list_cents,
        CAST(ROUND(ss.ss_sales_price*100) AS BIGINT)%100 sales_cents,
        CAST(ROUND(i.i_current_price*100) AS BIGINT)%100 item_cents
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk)
"""
template = r"""
WITH expanded AS MATERIALIZED (
  SELECT g.grp, manufact_id, syear, cost
  FROM base
  CROSS JOIN LATERAL (
    VALUES ('F'), (CASE WHEN {cond} THEN 'S' ELSE 'C' END)
  ) g(grp)
),
my AS MATERIALIZED (
  SELECT grp, manufact_id, syear, COUNT(*) AS cnt, SUM(cost) AS s1
  FROM expanded
  GROUP BY grp, manufact_id, syear
),
tr AS MATERIALIZED (
  SELECT y1.grp, y1.syear AS year1, y2.syear AS year2,
         SUM(y1.s1) / SUM(y1.cnt) AS a1,
         SUM(y2.s1) / SUM(y2.cnt) AS a2,
         COUNT(DISTINCT y1.manufact_id) AS n
  FROM my y1
  JOIN my y2 ON y1.grp = y2.grp
            AND y1.manufact_id = y2.manufact_id
            AND y2.syear = y1.syear + 1
  GROUP BY y1.grp, y1.syear, y2.syear
),
d AS (
  SELECT f.year1, f.a2 - f.a1 AS d_f, f.n AS n_f,
         s.a2 - s.a1 AS d_s, c.a2 - c.a1 AS d_c
  FROM tr f
  LEFT JOIN tr s ON s.grp = 'S' AND s.year1 = f.year1 AND s.year2 = f.year2
  LEFT JOIN tr c ON c.grp = 'C' AND c.year1 = f.year1 AND c.year2 = f.year2
  WHERE f.grp = 'F'
),
sup AS (SELECT *, n_f >= 0.10 * MAX(n_f) OVER () AS supported FROM d),
spk AS (
  SELECT *, supported AND d_f = MAX(CASE WHEN supported THEN d_f END) OVER () AS is_spike
  FROM sup
),
a AS (
  SELECT MAX(d_f) FILTER (WHERE is_spike) AS df,
         MAX(d_s) FILTER (WHERE is_spike) AS ds,
         MAX(d_c) FILTER (WHERE is_spike) AS dc,
         AVG(d_f) FILTER (WHERE supported AND NOT is_spike) AS base
  FROM spk
)
SELECT (df - dc) / NULLIF(df - base, 0) AS explanatory_power,
       (ds - base) / NULLIF(df - base, 0) AS concentration,
       LEAST(explanatory_power / 0.7, concentration / 3.5) AS pass_score
FROM a
"""
conditions=[]
for column in ["list_cents","sales_cents","item_cents"]:
  for width in [1,2,5,10,20,25,50]:
    for low in range(0,100,width):
      conditions.append(f"{column}>={low} AND {column}<{min(low+width,100)}")
  for cutoff in [5,10,20,25,50,75,90,95]:
    conditions.append(f"{column}<{cutoff}")
    conditions.append(f"{column}>={cutoff}")
con.loop(
    template,
    prefix=prefix,
    cond=conditions,
    top_k=0.99,
    order_by=[("pass_score", "desc")],
)
