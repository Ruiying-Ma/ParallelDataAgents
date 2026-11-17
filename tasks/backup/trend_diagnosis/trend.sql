WITH manufacturer_year_cost AS
  (SELECT i_manufact_id                AS manufact_id,
          d1.d_year                    AS syear,
          count(*)                     AS cnt,
          sum(ss_wholesale_cost)       AS s1
   FROM store_sales,
        date_dim d1,
        customer,
        item
   WHERE ss_sold_date_sk = d1.d_date_sk
     AND ss_customer_sk = c_customer_sk
     AND ss_item_sk = i_item_sk
   GROUP BY i_manufact_id,
            d1.d_year)
SELECT y1.syear                     AS year1,
       y2.syear                     AS year2,
       SUM(y1.s1) / SUM(y1.cnt)     AS avg_wholesale_cost_year1,
       SUM(y2.s1) / SUM(y2.cnt)     AS avg_wholesale_cost_year2,
       COUNT(DISTINCT y1.manufact_id) AS n_manufacturers
FROM manufacturer_year_cost y1,
     manufacturer_year_cost y2
WHERE y1.manufact_id = y2.manufact_id
  AND y2.syear      = y1.syear + 1
GROUP BY y1.syear,
         y2.syear
ORDER BY y1.syear;
