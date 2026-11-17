-- Ground truth (full runnable query): trend.sql's manufacturer_year_cost EXTENDED
-- to isolate the hidden sub-cohort behind the 2001->2002 spike. trend.sql exposes
-- the buyer's sale-time and current household only as non-null keys (ss_hdemo_sk,
-- c_current_hdemo_sk); this answer ADDS the demographic tables they point to --
-- household_demographics (hd1 = sale-time, hd2 = current) and income_band (ib1, ib2)
-- -- to reach hd_dep_count / ib_lower_bound, then filters to the two-predicate SHIFT:
--   income fell:      ib1.ib_lower_bound > ib2.ib_lower_bound
--   dependents rose:  hd2.hd_dep_count  > hd1.hd_dep_count
-- Neither predicate alone isolates the spike; the conjunction (~21% of the joined
-- rows) carries it. The added joins reproduce trend.sql's non-null filters, so the
-- pre-predicate population is identical to trend.sql -- the subgroup is a subset.
WITH manufacturer_year_cost AS
  (SELECT i_manufact_id                AS manufact_id,
          d1.d_year                    AS syear,
          count(*)                     AS cnt,
          sum(ss_wholesale_cost)       AS s1
   FROM store_sales,
        date_dim d1,
        customer,
        item,
        household_demographics hd1,
        household_demographics hd2,
        income_band ib1,
        income_band ib2
   WHERE ss_sold_date_sk = d1.d_date_sk
     AND ss_customer_sk = c_customer_sk
     AND ss_item_sk = i_item_sk
     AND ss_hdemo_sk = hd1.hd_demo_sk
     AND c_current_hdemo_sk = hd2.hd_demo_sk
     AND hd1.hd_income_band_sk = ib1.ib_income_band_sk
     AND hd2.hd_income_band_sk = ib2.ib_income_band_sk
     AND ib1.ib_lower_bound > ib2.ib_lower_bound
     AND hd2.hd_dep_count > hd1.hd_dep_count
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
