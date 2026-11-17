import duckdb
con=duckdb.connect("db.duckdb",read_only=True,memory_limit="8GB",threads=4)
prefix=r"""
WITH base AS MATERIALIZED (
 SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,
 ca.ca_city,ca.ca_county,ca.ca_state,ca.ca_gmt_offset,ca.ca_location_type,
 cca.ca_city AS cur_city,cca.ca_county AS cur_county,cca.ca_state AS cur_state,cca.ca_gmt_offset AS cur_gmt_offset,cca.ca_location_type AS cur_location_type,
 CAST(FLOOR(ss.ss_quantity/10)*10 AS INTEGER) AS quantity_band,
 CAST(FLOOR(ss.ss_list_price/10)*10 AS INTEGER) AS list_price_band,
 CAST(FLOOR(ss.ss_sales_price/10)*10 AS INTEGER) AS sales_price_band,
 CASE WHEN ss.ss_coupon_amt>0 THEN 'Y' ELSE 'N' END AS has_coupon,
 CASE WHEN ss.ss_ext_discount_amt>0 THEN 'Y' ELSE 'N' END AS has_discount,
 CASE WHEN ss.ss_net_profit<0 THEN 'loss' ELSE 'profit' END AS profit_status
 FROM store_sales ss JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
 JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk JOIN item i ON ss.ss_item_sk=i.i_item_sk
 LEFT JOIN customer_address ca ON ss.ss_addr_sk=ca.ca_address_sk LEFT JOIN customer_address cca ON c.c_current_addr_sk=cca.ca_address_sk)
"""
template = r"""
WITH g AS MATERIALIZED (
    SELECT {attr} AS val,
           manufact_id,
           syear,
           COUNT(*) AS cnt,
           SUM(cost) AS s1
    FROM base
    GROUP BY val, manufact_id, syear
),
fm AS MATERIALIZED (
    SELECT manufact_id, syear, SUM(cnt) AS cnt, SUM(s1) AS s1
    FROM g
    GROUP BY manufact_id, syear
),
vals AS MATERIALIZED (
    SELECT val
    FROM g
    WHERE val IS NOT NULL
    GROUP BY val
    HAVING SUM(cnt) >= 20
),
f AS MATERIALIZED (
    SELECT y1.syear AS year1,
           y2.syear AS year2,
           SUM(y1.s1) / SUM(y1.cnt) AS a1,
           SUM(y2.s1) / SUM(y2.cnt) AS a2,
           COUNT(DISTINCT y1.manufact_id) AS n
    FROM fm y1
    JOIN fm y2 ON y1.manufact_id = y2.manufact_id
              AND y2.syear = y1.syear + 1
    GROUP BY y1.syear, y2.syear
),
s AS MATERIALIZED (
    SELECT y1.val,
           y1.syear AS year1,
           y2.syear AS year2,
           SUM(y1.s1) / SUM(y1.cnt) AS a1,
           SUM(y2.s1) / SUM(y2.cnt) AS a2
    FROM g y1
    JOIN g y2 ON y1.val IS NOT DISTINCT FROM y2.val
             AND y1.manufact_id = y2.manufact_id
             AND y2.syear = y1.syear + 1
    JOIN vals v ON y1.val IS NOT DISTINCT FROM v.val
    GROUP BY y1.val, y1.syear, y2.syear
),
cm AS MATERIALIZED (
    SELECT v.val,
           fm.manufact_id,
           fm.syear,
           fm.cnt - COALESCE(g.cnt, 0) AS cnt,
           fm.s1 - COALESCE(g.s1, 0) AS s1
    FROM vals v
    CROSS JOIN fm
    LEFT JOIN g ON g.val IS NOT DISTINCT FROM v.val
               AND g.manufact_id = fm.manufact_id
               AND g.syear = fm.syear
    WHERE fm.cnt - COALESCE(g.cnt, 0) > 0
),
c AS MATERIALIZED (
    SELECT y1.val,
           y1.syear AS year1,
           y2.syear AS year2,
           SUM(y1.s1) / SUM(y1.cnt) AS a1,
           SUM(y2.s1) / SUM(y2.cnt) AS a2
    FROM cm y1
    JOIN cm y2 ON y1.val IS NOT DISTINCT FROM y2.val
              AND y1.manufact_id = y2.manufact_id
              AND y2.syear = y1.syear + 1
    GROUP BY y1.val, y1.syear, y2.syear
),
d AS MATERIALIZED (
    SELECT v.val,
           f.year1,
           f.a2 - f.a1 AS d_f,
           f.n AS n_f,
           s.a2 - s.a1 AS d_s,
           c.a2 - c.a1 AS d_c
    FROM vals v
    CROSS JOIN f
    LEFT JOIN s ON s.val IS NOT DISTINCT FROM v.val
               AND s.year1 = f.year1 AND s.year2 = f.year2
    LEFT JOIN c ON c.val IS NOT DISTINCT FROM v.val
               AND c.year1 = f.year1 AND c.year2 = f.year2
),
sup AS (
    SELECT *, n_f >= 0.10 * MAX(n_f) OVER () AS supported
    FROM d
),
spk AS (
    SELECT *,
           supported
           AND d_f = MAX(CASE WHEN supported THEN d_f END)
                     OVER (PARTITION BY val) AS is_spike
    FROM sup
),
scores AS (
    SELECT val,
           MAX(d_f) FILTER (WHERE is_spike) AS df,
           MAX(d_s) FILTER (WHERE is_spike) AS ds,
           MAX(d_c) FILTER (WHERE is_spike) AS dc,
           AVG(d_f) FILTER (WHERE supported AND NOT is_spike) AS base_delta
    FROM spk
    GROUP BY val
),
ranked AS (
    SELECT CAST(val AS VARCHAR) AS subgroup_value,
           (df - dc) / NULLIF(df - base_delta, 0) AS explanatory_power,
           (ds - base_delta) / NULLIF(df - base_delta, 0) AS concentration
    FROM scores
)
SELECT subgroup_value,
       explanatory_power,
       concentration,
       LEAST(explanatory_power / 0.7, concentration / 3.5) AS pass_score
FROM ranked
WHERE explanatory_power IS NOT NULL AND concentration IS NOT NULL
ORDER BY pass_score DESC
LIMIT 1
"""
attrs=["ca_city","ca_county","ca_state","ca_gmt_offset","ca_location_type","cur_city","cur_county","cur_state","cur_gmt_offset","cur_location_type","quantity_band","list_price_band","sales_price_band","has_coupon","has_discount","profit_status"]
con.loop(template,prefix=prefix,attr=attrs,top_k=0.5,order_by=[("pass_score","desc")])
