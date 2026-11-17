import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="10GB", threads=4)
prefix = r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id manufact_id,d.d_year syear,ss.ss_wholesale_cost cost,
        ss.ss_list_price,ss.ss_sales_price,ss.ss_promo_sk,d.d_holiday,d.d_weekend,
        i.i_container,p.p_response_target,p.p_channel_dmail,p.p_channel_email,
        p.p_channel_catalog,p.p_channel_tv,p.p_channel_radio,p.p_channel_press,
        p.p_channel_event,p.p_channel_demo,p.p_purpose,p.p_discount_active
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk
 LEFT JOIN promotion p ON ss.ss_promo_sk=p.p_promo_sk)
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
promo_conditions=["ss_promo_sk IS NULL","ss_promo_sk IS NOT NULL","p_discount_active='N'","p_discount_active='Y'","p_channel_dmail='N'","p_channel_email='N'","p_channel_catalog='N'","p_channel_tv='N'","p_channel_radio='N'","p_channel_press='N'","p_channel_event='N'","p_channel_demo='N'","p_purpose='Unknown'","p_response_target=1"]
for price in [25,50,75,100,125,150]:
  for promo_condition in promo_conditions:
    conditions.append(f"ss_list_price < {price} AND {promo_condition}")
for list_price in [50,75,100,125]:
  for sales_price in [25,50,75]:
    conditions.append(f"ss_list_price < {list_price} AND ss_sales_price < {sales_price} AND ss_promo_sk IS NULL")
    conditions.append(f"ss_list_price < {list_price} AND ss_sales_price < {sales_price} AND p_discount_active='N'")
for extra in ["d_holiday='N'","d_weekend='N'","i_container='Unknown'"]:
  for price in [50,75,100,125]:
    conditions.append(f"ss_list_price < {price} AND ss_promo_sk IS NULL AND {extra}")
con.loop(
    template,
    prefix=prefix,
    cond=conditions,
    top_k=0.5,
    order_by=[("pass_score", "desc")],
)
