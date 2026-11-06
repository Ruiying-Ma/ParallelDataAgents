-- =============================================================================
-- GROUND TRUTH — correlated_pairs_v1 task  (CORDS pairing model)
-- =============================================================================
-- A candidate is a triple (a1, a2, P): two RAW native columns and a pairing rule
-- P. The injected answer is:
--
--     a1 = online_order.onl_coupon_amt
--     a2 = depot.dep_warehouse_sq_ft
--     P  = online_order.onl_warehouse_sk = depot.dep_warehouse_sk   (single FK->PK)
--
-- (Original TPC-DS names before de-identification:
--      web_sales.ws_coupon_amt  ~  warehouse.w_warehouse_sq_ft
--      via  web_sales.ws_warehouse_sk = warehouse.w_warehouse_sk)
--
-- How they are correlated:
--   onl_coupon_amt (an existing native column) was overwritten with values
--   synthesized from the fulfilling warehouse's floor space (dep_warehouse_sq_ft),
--   reached by the sale's single warehouse FK, plus Gaussian noise tuned to
--   |Pearson| ≈ 0.93. Both columns are raw (no aggregation on either side). The
--   correlation grain is one row per web sale, so it spans far more than 10,000
--   value-pairs.
--
--   correlated_pairs' former planted column pos_transaction.ptx_extended_warranty_months
--   still exists (schema parity) but is independent noise here.
--
-- These names match the shipped, de-identified db.duckdb. Run against that DB.
-- =============================================================================

SELECT corr(o.onl_coupon_amt, d.dep_warehouse_sq_ft) AS planted_pearson,  -- ≈ +0.93
       count(*)                                      AS pair_rows          -- > 10,000
FROM online_order o
JOIN depot d ON o.onl_warehouse_sk = d.dep_warehouse_sk
WHERE o.onl_coupon_amt IS NOT NULL AND d.dep_warehouse_sq_ft IS NOT NULL;
