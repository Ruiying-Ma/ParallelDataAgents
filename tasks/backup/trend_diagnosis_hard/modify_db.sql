BEGIN TRANSACTION;

-- Hidden cause:
-- In 2002, a dirty ERP feed inflated ss_wholesale_cost for a sub-cohort of
-- store sales that survive the Q64 (avg-wholesale) cross-channel bundle.
-- The sub-cohort is defined by two joint predicates on the sale-time vs
-- current household profile:
--   1) current income band lower than at sale (ib2.ib_lower_bound < ib1.ib_lower_bound)
--   2) more dependents now than at sale       (hd2.hd_dep_count   > hd1.hd_dep_count)
--
-- Neither predicate alone isolates the spike. Under the Q64 bundle the
-- marital-status change forces many customers' income band and dependent
-- counts to differ as well; each single-factor view therefore looks
-- saturated, not anomalous. The conjunction (~22% of Q64's post-self-join
-- 2002 cohort) is what drives the spike, and it spans every i_color and
-- a wide range of i_current_price values, so the usual color / price /
-- category sanity checks stay flat.
--
-- Compared with the narrow tpcds_64 task, this variant relaxes the item
-- filters: the bundle is built without an i_color whitelist and without
-- any i_current_price band, so the modification touches a far larger set
-- of store_sales rows while keeping the same hidden-cohort definition.
--
-- The update replaces ss_wholesale_cost with old * 2.6 (rounded), and
-- recomputes ss_ext_wholesale_cost and ss_net_profit to preserve the
-- TPC-DS accounting invariants.
--
-- To keep the modification within the existing value ranges of db.duckdb,
-- candidate rows whose post-update values would fall outside the empirical
-- ranges of the affected columns are excluded from the update:
--   ss_wholesale_cost     in [1.00, 100.00]
--   ss_ext_wholesale_cost in [1.00, 10000.00]
--   ss_net_profit         in [-9998.00, 9776.48]

CREATE OR REPLACE TEMP TABLE _q64_bundle AS
WITH cs_ui AS (
  SELECT cs_item_sk
  FROM catalog_sales
  JOIN catalog_returns
    ON cs_item_sk = cr_item_sk
   AND cs_order_number = cr_order_number
  GROUP BY cs_item_sk
  HAVING SUM(cs_ext_list_price) >
         2 * SUM(cr_refunded_cash + cr_reversed_charge + cr_store_credit)
)
SELECT
  ss.rowid                             AS row_id,
  d1.d_year                            AS sold_year,
  s.s_store_name                       AS s_store_name,
  s.s_zip                              AS store_zip,
  ss.ss_item_sk                        AS ss_item_sk,
  ss.ss_quantity                       AS qty,
  ss.ss_ext_sales_price                AS ext_sales,
  ss.ss_wholesale_cost                 AS old_whs,
  ROUND(ss.ss_wholesale_cost * 2.6, 2) AS new_whs,
  ib1.ib_lower_bound                   AS sold_income_lb,
  ib2.ib_lower_bound                   AS current_income_lb,
  hd1.hd_dep_count                     AS sold_dep_count,
  hd2.hd_dep_count                     AS current_dep_count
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
  AND d1.d_year IN (2001, 2002);

-- Only rows whose (store_name, store_zip, item_sk) triple also appears in
-- the 2001 bundle survive Q64's self-join with their 2001 partner, and are
-- therefore the only 2002 rows that feed the 2001->2002 year2 average.
CREATE OR REPLACE TEMP TABLE _shared_pairs AS
SELECT
  b1.s_store_name,
  b1.store_zip,
  b1.ss_item_sk
FROM _q64_bundle AS b1
JOIN _q64_bundle AS b2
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
FROM _q64_bundle AS qb
JOIN _shared_pairs AS sp
  ON qb.s_store_name = sp.s_store_name
 AND qb.store_zip    = sp.store_zip
 AND qb.ss_item_sk   = sp.ss_item_sk
WHERE qb.sold_year           = 2002
  AND qb.current_income_lb   < qb.sold_income_lb
  AND qb.current_dep_count   > qb.sold_dep_count
  AND qb.new_whs             > qb.old_whs
  -- Keep post-update values inside db.duckdb's existing column ranges.
  AND qb.new_whs                            <= 100.00
  AND qb.qty * qb.new_whs                   <= 10000.00
  AND qb.ext_sales - qb.qty * qb.new_whs    >= -9998.00;

UPDATE store_sales AS ss
SET
  ss_wholesale_cost     = tr.new_whs,
  ss_ext_wholesale_cost = tr.qty * tr.new_whs,
  ss_net_profit         = tr.ext_sales - tr.qty * tr.new_whs
FROM _target_rows AS tr
WHERE ss.rowid = tr.row_id;

COMMIT;