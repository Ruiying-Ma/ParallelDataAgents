BEGIN TRANSACTION;
-- Hidden cause (trend_diagnosis_v2):
-- In 2002, a dirty ERP feed inflated ss_wholesale_cost for a sub-cohort of
-- store sales. trend.sql (v2) surfaces it as a 2001->2002 spike in the average
-- wholesale cost per sale line over (product, store) pairs sold in consecutive years.
-- The sub-cohort is the customers whose current income tier does not match their
-- current household size (an either-or of two halves):
--   (ib2.ib_lower_bound >= 100000) <> (hd2.hd_dep_count >= 5)
--   i.e. income >= $100k with 0-4 dependents, or income < $100k with 5-9 dependents.
-- Both halves split their column evenly, so every value of every single column (and
-- every sale-time vs current change) holds the same 50% share of the sub-cohort: no
-- one-column or change scan shows a signal; only the joint income x household view does.
--
-- v2 vs the original (trend_diagnosis_hard): trend.sql no longer restricts
-- cross_sales to returned sales of catalog-checked items bought by customers whose
-- marital status changed, and no longer requires cs2.cnt <= cs1.cnt. This script
-- mirrors that: the candidate pool is EVERY 2001/2002 store sale (no store_returns /
-- cs_ui / marital-status filters); otherwise the logic is unchanged -- only
-- (store, item) pairs sold in both 2001 and 2002 are touched, and ALL 2002 sales of
-- those pairs are updated (subject to the range rule below), as follows.
--
-- The 2002 sales in those pairs are updated: the sub-cohort's ss_wholesale_cost becomes
-- old * 2.0 and everyone else's old * 0.95 (rounded) -- a mis-mapped cost tier: one
-- segment charged the expensive tier, the rest the cheaper one. ss_ext_wholesale_cost
-- and ss_net_profit are recomputed to preserve the TPC-DS accounting invariants.
--
-- To keep the modification within the existing value ranges of db.duckdb,
-- candidate rows whose post-update values would fall outside the empirical
-- ranges of the affected columns are excluded from the update:
--   ss_wholesale_cost     in [1.00, 100.00]
--   ss_ext_wholesale_cost in [1.00, 10000.00]
--   ss_net_profit         in [-9998.00, 9776.48]
CREATE OR REPLACE TEMP TABLE _bundle AS
SELECT
  ss.rowid                             AS row_id,
  d1.d_year                            AS sold_year,
  s.s_store_name                       AS s_store_name,
  s.s_zip                              AS store_zip,
  ss.ss_item_sk                        AS ss_item_sk,
  ss.ss_quantity                       AS qty,
  ss.ss_ext_sales_price                AS ext_sales,
  ss.ss_wholesale_cost                 AS old_whs,
  ROUND(ss.ss_wholesale_cost * CASE WHEN (ib2.ib_lower_bound >= 100000) <> (hd2.hd_dep_count >= 5)
                                     THEN 2.0 ELSE 0.95 END, 2) AS new_whs,
  ib1.ib_lower_bound                   AS sold_income_lb,
  ib2.ib_lower_bound                   AS current_income_lb,
  hd1.hd_dep_count                     AS sold_dep_count,
  hd2.hd_dep_count                     AS current_dep_count
FROM store_sales AS ss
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
WHERE d1.d_year IN (2001, 2002);

-- Only rows whose (store_name, store_zip, item_sk) triple also appears in
-- the 2001 bundle survive Q64's self-join with their 2001 partner, and are
-- therefore the only 2002 rows that feed the 2001->2002 year2 average.
CREATE OR REPLACE TEMP TABLE _shared_pairs AS
SELECT
  b1.s_store_name,
  b1.store_zip,
  b1.ss_item_sk
FROM _bundle AS b1
JOIN _bundle AS b2
  ON b1.s_store_name = b2.s_store_name
 AND b1.store_zip    = b2.store_zip
 AND b1.ss_item_sk   = b2.ss_item_sk
WHERE b1.sold_year = 2001
  AND b2.sold_year = 2002
GROUP BY 1, 2, 3;

CREATE OR REPLACE TEMP TABLE _target_rows AS
SELECT DISTINCT
  qb.row_id,
  qb.qty,
  qb.ext_sales,
  qb.old_whs,
  qb.new_whs
FROM _bundle AS qb
JOIN _shared_pairs AS sp
  ON qb.s_store_name = sp.s_store_name
 AND qb.store_zip    = sp.store_zip
 AND qb.ss_item_sk   = sp.ss_item_sk
WHERE qb.sold_year           = 2002
  AND qb.new_whs             <> qb.old_whs
  -- Keep post-update values inside db.duckdb's existing column ranges.
  AND qb.new_whs                 BETWEEN 1.00 AND 100.00
  AND qb.qty * qb.new_whs                   <= 10000.00
  AND qb.ext_sales - qb.qty * qb.new_whs BETWEEN -9998.00 AND 9776.48;

UPDATE store_sales AS ss
SET
  ss_wholesale_cost     = tr.new_whs,
  ss_ext_wholesale_cost = tr.qty * tr.new_whs,
  ss_net_profit         = tr.ext_sales - tr.qty * tr.new_whs
FROM _target_rows AS tr
WHERE ss.rowid = tr.row_id;

COMMIT;