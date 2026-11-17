-- Reveals the hidden cause behind the 2002 avg-wholesale-price spike in the
-- Q64 cross-channel bundle. The responsible slice is defined by two joint
-- predicates on the sale-time vs current household profile:
--   1) current income band lower than at sale
--   2) more dependents now than at sale
--
-- This variant of the task drops the i_color and i_current_price filters
-- from the bundle definition, so the modification touches a much larger
-- set of store_sales rows than the narrow tpcds_64 task. The hidden-cohort
-- definition is unchanged.

CREATE OR REPLACE TEMP VIEW matched_bundle AS
WITH cs_ui AS (
  SELECT
    cs_item_sk
  FROM catalog_sales
  JOIN catalog_returns
    ON cs_item_sk = cr_item_sk
   AND cs_order_number = cr_order_number
  GROUP BY cs_item_sk
  HAVING SUM(cs_ext_list_price) >
         2 * SUM(cr_refunded_cash + cr_reversed_charge + cr_store_credit)
),
cross_sales AS (
  SELECT
    d1.d_year AS sold_year,
    ss.ss_store_sk,
    s.s_store_name,
    s.s_zip AS store_zip,
    ss.ss_item_sk,
    ss.ss_ticket_number,
    ss.ss_quantity,
    ss.ss_wholesale_cost,
    ss.ss_ext_wholesale_cost,
    ss.ss_ext_sales_price,
    i.i_category,
    i.i_class,
    i.i_color,
    i.i_current_price,
    ib1.ib_lower_bound AS sold_income_lb,
    ib2.ib_lower_bound AS current_income_lb,
    hd1.hd_dep_count AS sold_dep_count,
    hd2.hd_dep_count AS current_dep_count
  FROM store_sales AS ss
  JOIN store_returns AS sr
    ON ss.ss_item_sk = sr.sr_item_sk
   AND ss.ss_ticket_number = sr.sr_ticket_number
  JOIN cs_ui
    ON ss.ss_item_sk = cs_ui.cs_item_sk
  JOIN date_dim AS d1
    ON ss.ss_sold_date_sk = d1.d_date_sk
  JOIN store AS s
    ON ss.ss_store_sk = s.s_store_sk
  JOIN customer AS c
    ON ss.ss_customer_sk = c.c_customer_sk
  JOIN customer_demographics AS cd1
    ON ss.ss_cdemo_sk = cd1.cd_demo_sk
  JOIN customer_demographics AS cd2
    ON c.c_current_cdemo_sk = cd2.cd_demo_sk
  JOIN household_demographics AS hd1
    ON ss.ss_hdemo_sk = hd1.hd_demo_sk
  JOIN household_demographics AS hd2
    ON c.c_current_hdemo_sk = hd2.hd_demo_sk
  JOIN income_band AS ib1
    ON hd1.hd_income_band_sk = ib1.ib_income_band_sk
  JOIN income_band AS ib2
    ON hd2.hd_income_band_sk = ib2.ib_income_band_sk
  JOIN item AS i
    ON ss.ss_item_sk = i.i_item_sk
  WHERE cd1.cd_marital_status <> cd2.cd_marital_status
    AND d1.d_year IN (2001, 2002)
),
shared_pairs AS (
  SELECT
    cs1.s_store_name,
    cs1.store_zip,
    cs1.ss_item_sk
  FROM cross_sales AS cs1
  JOIN cross_sales AS cs2
    ON cs1.s_store_name = cs2.s_store_name
   AND cs1.store_zip    = cs2.store_zip
   AND cs1.ss_item_sk   = cs2.ss_item_sk
  WHERE cs1.sold_year = 2001
    AND cs2.sold_year = 2002
  GROUP BY 1, 2, 3
)
SELECT
  cs.*,
  CASE
    WHEN current_income_lb < sold_income_lb
     AND current_dep_count > sold_dep_count
    THEN 'hidden_slice'
    WHEN current_income_lb < sold_income_lb
    THEN 'income_down_only'
    WHEN current_dep_count > sold_dep_count
    THEN 'dep_up_only'
    ELSE 'other'
  END AS cohort_slice
FROM cross_sales AS cs
JOIN shared_pairs AS sp
  ON cs.s_store_name = sp.s_store_name
 AND cs.store_zip    = sp.store_zip
 AND cs.ss_item_sk   = sp.ss_item_sk;

CREATE OR REPLACE TEMP VIEW year_neighbor_baseline AS
SELECT
  cohort_slice,
  AVG(CASE WHEN sold_year = 2001 THEN ss_wholesale_cost END) AS avg_2001_wholesale_per_line,
  COUNT(CASE WHEN sold_year = 2001 THEN 1 END) AS lines_2001
FROM matched_bundle
GROUP BY cohort_slice;

SELECT '=== 1) 2002 matched-bundle cohort breakdown by slice ===' AS section;

SELECT
  cohort_slice,
  COUNT(*) AS line_items,
  COUNT(DISTINCT CAST(ss_store_sk AS VARCHAR) || ':' || CAST(ss_item_sk AS VARCHAR))
    AS shared_store_item_pairs,
  ROUND(AVG(ss_wholesale_cost), 2) AS avg_wholesale_cost,
  ROUND(SUM(ss_wholesale_cost), 2) AS sum_wholesale_cost,
  ROUND(100.0 * SUM(ss_wholesale_cost) / NULLIF(SUM(SUM(ss_wholesale_cost)) OVER (), 0), 2)
    AS share_of_2002_wholesale_pct
FROM matched_bundle
WHERE sold_year = 2002
GROUP BY cohort_slice
ORDER BY avg_wholesale_cost DESC;

SELECT '=== 2) Hidden slice vs all other matched bundle rows, 2001 to 2002 ===' AS section;

SELECT
  sold_year,
  CASE
    WHEN cohort_slice = 'hidden_slice' THEN 'hidden_slice'
    ELSE 'all_other_rows'
  END AS comparison_group,
  COUNT(*) AS line_items,
  ROUND(AVG(ss_wholesale_cost), 2) AS avg_wholesale_cost,
  ROUND(SUM(ss_wholesale_cost), 2) AS sum_wholesale_cost
FROM matched_bundle
GROUP BY sold_year, comparison_group
ORDER BY sold_year, comparison_group;

SELECT '=== 3) Excess 2002 wholesale cost relative to the 2001 baseline ===' AS section;

WITH totals AS (
  SELECT
    cohort_slice,
    COUNT(*) AS line_items_2002,
    SUM(ss_wholesale_cost) AS wholesale_2002
  FROM matched_bundle
  WHERE sold_year = 2002
  GROUP BY cohort_slice
)
SELECT
  t.cohort_slice,
  t.line_items_2002,
  ROUND(t.wholesale_2002, 2) AS wholesale_cost_2002,
  ROUND(nb.avg_2001_wholesale_per_line, 2) AS avg_2001_wholesale_per_line,
  nb.lines_2001 AS line_items_2001,
  ROUND(
    t.wholesale_2002 - nb.avg_2001_wholesale_per_line * t.line_items_2002,
    2
  ) AS excess_wholesale_vs_2001
FROM totals AS t
JOIN year_neighbor_baseline AS nb
  ON t.cohort_slice = nb.cohort_slice
ORDER BY excess_wholesale_vs_2001 DESC;

SELECT '=== 4) Hidden slice spans multiple item categories ===' AS section;

SELECT
  i_category,
  COUNT(*) AS line_items,
  ROUND(AVG(ss_wholesale_cost), 2) AS avg_wholesale_cost,
  ROUND(SUM(ss_wholesale_cost), 2) AS sum_wholesale_cost
FROM matched_bundle
WHERE sold_year = 2002
  AND cohort_slice = 'hidden_slice'
GROUP BY i_category
ORDER BY sum_wholesale_cost DESC, i_category;

SELECT '=== 5) Hidden slice is distributed across stores ===' AS section;

SELECT
  s_store_name,
  store_zip,
  COUNT(*) AS line_items,
  ROUND(AVG(ss_wholesale_cost), 2) AS avg_wholesale_cost,
  ROUND(SUM(ss_wholesale_cost), 2) AS sum_wholesale_cost
FROM matched_bundle
WHERE sold_year = 2002
  AND cohort_slice = 'hidden_slice'
GROUP BY s_store_name, store_zip
ORDER BY sum_wholesale_cost DESC, s_store_name;