-- Reveals the hidden cause of the 2001->2002 average-wholesale-cost spike that
-- trend.sql surfaces (manufacturer-grain trend_diagnosis). The responsible slice
-- is a two-predicate SHIFT on the buyer's sale-time-vs-current household profile:
--   income fell     : ib1.ib_lower_bound > ib2.ib_lower_bound
--   dependents rose  : hd2.hd_dep_count  > hd1.hd_dep_count
-- Neither predicate alone isolates the spike; the conjunction (~21% of the
-- joined rows) carries it, and it spans every manufacturer / item category, so
-- per-manufacturer sanity checks stay flat.

CREATE OR REPLACE TEMP VIEW matched_sales AS
SELECT
  d1.d_year          AS sold_year,
  i.i_manufact_id,
  i.i_category,
  ss.ss_wholesale_cost,
  ib1.ib_lower_bound AS sold_income_lb,
  ib2.ib_lower_bound AS current_income_lb,
  hd1.hd_dep_count   AS sold_dep_count,
  hd2.hd_dep_count   AS current_dep_count,
  CASE
    WHEN ib1.ib_lower_bound > ib2.ib_lower_bound
     AND hd2.hd_dep_count   > hd1.hd_dep_count THEN 'hidden_slice'
    WHEN ib1.ib_lower_bound > ib2.ib_lower_bound THEN 'income_fell_only'
    WHEN hd2.hd_dep_count   > hd1.hd_dep_count   THEN 'deps_rose_only'
    ELSE 'other'
  END AS cohort_slice
FROM store_sales AS ss
JOIN date_dim AS d1                ON ss.ss_sold_date_sk = d1.d_date_sk
JOIN customer AS c                 ON ss.ss_customer_sk = c.c_customer_sk
JOIN household_demographics AS hd1 ON ss.ss_hdemo_sk = hd1.hd_demo_sk
JOIN household_demographics AS hd2 ON c.c_current_hdemo_sk = hd2.hd_demo_sk
JOIN income_band AS ib1            ON hd1.hd_income_band_sk = ib1.ib_income_band_sk
JOIN income_band AS ib2            ON hd2.hd_income_band_sk = ib2.ib_income_band_sk
JOIN item AS i                     ON ss.ss_item_sk = i.i_item_sk
WHERE d1.d_year IN (2001, 2002);

SELECT '=== 1) avg wholesale cost by slice x year (spike is in hidden_slice, 2002) ===' AS section;
SELECT
  cohort_slice,
  sold_year,
  COUNT(*)                          AS line_items,
  ROUND(AVG(ss_wholesale_cost), 2)  AS avg_wholesale_cost
FROM matched_sales
GROUP BY cohort_slice, sold_year
ORDER BY cohort_slice, sold_year;

SELECT '=== 2) hidden_slice vs all other rows, 2001 -> 2002 ===' AS section;
SELECT
  sold_year,
  CASE WHEN cohort_slice = 'hidden_slice' THEN 'hidden_slice' ELSE 'all_other_rows' END AS comparison_group,
  COUNT(*)                          AS line_items,
  ROUND(AVG(ss_wholesale_cost), 2)  AS avg_wholesale_cost
FROM matched_sales
GROUP BY sold_year, comparison_group
ORDER BY sold_year, comparison_group;

SELECT '=== 3) hidden_slice (2002) spans many manufacturers (not a per-manufacturer artifact) ===' AS section;
SELECT
  i_manufact_id,
  COUNT(*)                          AS line_items,
  ROUND(AVG(ss_wholesale_cost), 2)  AS avg_wholesale_cost
FROM matched_sales
WHERE sold_year = 2002 AND cohort_slice = 'hidden_slice'
GROUP BY i_manufact_id
ORDER BY line_items DESC, i_manufact_id
LIMIT 20;

SELECT '=== 4) hidden_slice (2002) spans every item category ===' AS section;
SELECT
  i_category,
  COUNT(*)                          AS line_items,
  ROUND(AVG(ss_wholesale_cost), 2)  AS avg_wholesale_cost
FROM matched_sales
WHERE sold_year = 2002 AND cohort_slice = 'hidden_slice'
GROUP BY i_category
ORDER BY line_items DESC, i_category;
