import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="10GB", threads=4)
prefix = r"""
WITH inventory_status AS MATERIALIZED (
  SELECT inv_date_sk,inv_item_sk,MIN(inv_quantity_on_hand) min_qoh,
         MAX(inv_quantity_on_hand) max_qoh,AVG(inv_quantity_on_hand) avg_qoh,
         SUM(inv_quantity_on_hand) total_qoh,COUNT(*) warehouse_count,
         COUNT(*) FILTER(WHERE inv_quantity_on_hand=0) stockout_warehouses,
         COUNT(*) FILTER(WHERE inv_quantity_on_hand<10) low_stock_warehouses
  FROM inventory GROUP BY inv_date_sk,inv_item_sk
),
base AS MATERIALIZED (
  SELECT i.i_manufact_id AS manufact_id,d.d_year AS syear,ss.ss_wholesale_cost AS cost,
         inv.min_qoh,inv.max_qoh,inv.avg_qoh,inv.total_qoh,inv.warehouse_count,
         inv.stockout_warehouses,inv.low_stock_warehouses,
         inv.inv_item_sk IS NOT NULL AS has_inventory_snapshot
  FROM store_sales ss
  JOIN date_dim d ON ss.ss_sold_date_sk=d.d_date_sk
  JOIN customer c ON ss.ss_customer_sk=c.c_customer_sk
  JOIN item i ON ss.ss_item_sk=i.i_item_sk
  LEFT JOIN inventory_status inv ON inv.inv_date_sk=ss.ss_sold_date_sk AND inv.inv_item_sk=ss.ss_item_sk
)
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
conditions=["has_inventory_snapshot","NOT has_inventory_snapshot","stockout_warehouses>0","low_stock_warehouses>0"]
for column,thresholds in {
  "min_qoh":[0,5,10,20,50,100,250,500],
  "max_qoh":[0,10,25,50,100,250,500,750],
  "avg_qoh":[10,25,50,100,250,500,750],
  "total_qoh":[100,250,500,1000,2500,5000,10000],
  "warehouse_count":[1,2,3,5,10]
}.items():
  for threshold in thresholds:
    conditions.append(f"{column}<={threshold}")
    conditions.append(f"{column}>{threshold}")
con.loop(
    template,
    prefix=prefix,
    cond=conditions,
    top_k=0.15,
    order_by=[("pass_score", "desc")],
)
