BEGIN TRANSACTION;

-- Hidden cause (manufacturer-grain trend_diagnosis):
-- In 2002 a dirty ERP feed inflated ss_wholesale_cost for a hidden sub-cohort of
-- store sales, which trend.sql surfaces as a 2001->2002 spike in the average
-- wholesale cost per manufacturer (SUM(ss_wholesale_cost)/COUNT over the
-- manufacturer-level year-over-year self-join).
--
-- The sub-cohort is defined by a two-predicate SHIFT on the buyer's sale-time vs
-- current household profile:
--   1) income fell     : ib1.ib_lower_bound > ib2.ib_lower_bound
--   2) dependents rose  : hd2.hd_dep_count  > hd1.hd_dep_count
-- (ib1/hd1 = the sale's household; ib2/hd2 = the customer's CURRENT household).
--
-- Neither predicate alone isolates the spike: sale-time and current household
-- profiles are independent, so each single factor covers ~45-48% of the joined
-- rows and looks saturated, while the conjunction (~21%) is where the spike
-- concentrates. The cohort spans every manufacturer / item / price, so the usual
-- per-manufacturer sanity checks stay flat.
--
-- The update replaces ss_wholesale_cost with old * 2.6 (rounded) and recomputes
-- ss_ext_wholesale_cost / ss_net_profit to preserve the TPC-DS accounting
-- invariants. Rows whose post-update values would leave db.duckdb's existing
-- column ranges are excluded:
--   ss_wholesale_cost     <= 100.00
--   ss_ext_wholesale_cost <= 10000.00
--   ss_net_profit         >= -9998.00

-- Target: 2002 store sales in the hidden shift cohort whose inflated values stay
-- within column ranges.
CREATE OR REPLACE TEMP TABLE _target_rows AS
SELECT DISTINCT
  ss.rowid                             AS row_id,
  ss.ss_quantity                       AS qty,
  ss.ss_ext_sales_price                AS ext_sales,
  ROUND(ss.ss_wholesale_cost * 2.6, 2) AS new_whs
FROM store_sales AS ss
JOIN date_dim AS d1                ON ss.ss_sold_date_sk = d1.d_date_sk
JOIN customer AS c                 ON ss.ss_customer_sk = c.c_customer_sk
JOIN household_demographics AS hd1 ON ss.ss_hdemo_sk = hd1.hd_demo_sk
JOIN household_demographics AS hd2 ON c.c_current_hdemo_sk = hd2.hd_demo_sk
JOIN income_band AS ib1            ON hd1.hd_income_band_sk = ib1.ib_income_band_sk
JOIN income_band AS ib2            ON hd2.hd_income_band_sk = ib2.ib_income_band_sk
JOIN item AS i                     ON ss.ss_item_sk = i.i_item_sk
WHERE d1.d_year = 2002
  AND ib1.ib_lower_bound > ib2.ib_lower_bound
  AND hd2.hd_dep_count   > hd1.hd_dep_count
  AND ROUND(ss.ss_wholesale_cost * 2.6, 2) > ss.ss_wholesale_cost
  AND ROUND(ss.ss_wholesale_cost * 2.6, 2)                              <= 100.00
  AND ss.ss_quantity * ROUND(ss.ss_wholesale_cost * 2.6, 2)            <= 10000.00
  AND ss.ss_ext_sales_price - ss.ss_quantity * ROUND(ss.ss_wholesale_cost * 2.6, 2) >= -9998.00;

UPDATE store_sales AS ss
SET
  ss_wholesale_cost     = tr.new_whs,
  ss_ext_wholesale_cost = tr.qty * tr.new_whs,
  ss_net_profit         = tr.ext_sales - tr.qty * tr.new_whs
FROM _target_rows AS tr
WHERE ss.rowid = tr.row_id;

COMMIT;
