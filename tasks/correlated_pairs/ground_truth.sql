-- =============================================================================
-- GROUND TRUTH — correlated_pairs task  (CORDS pairing model)
-- =============================================================================
-- A candidate is a triple (a1, a2, P): two RAW native columns and a pairing rule
-- P. The injected answer is:
--
--     a1 = pos_transaction.ptx_extended_warranty_months
--     a2 = client_profile.prf_purchase_estimate
--     P  = pos_transaction.ptx_cdemo_sk = client_profile.prf_demo_sk   (single FK->PK)
--
-- (Original TPC-DS names before de-identification:
--      store_sales.ss_extended_warranty_months  ~  customer_demographics.cd_purchase_estimate
--      via  store_sales.ss_cdemo_sk = customer_demographics.cd_demo_sk)
--
-- How they are correlated:
--   ptx_extended_warranty_months is the extended-warranty length (0..36 months)
--   purchased on a store sale. It was synthesized from the buyer demographic's
--   estimated purchase budget (prf_purchase_estimate), reached by the sale's single
--   customer-demographic FK, plus Gaussian noise tuned to |Pearson| ≈ 0.93. Both
--   columns are raw (no aggregation on either side). The correlation grain is one
--   row per store sale, so it spans > 2,000,000 value-pairs (>> 10,000).
--
--   Single natural pairing rule: store_sales carries exactly one customer-demographic
--   FK (ss_cdemo_sk), so given (a1, a2) the pairing rule P is unambiguous — there is
--   no bill-to/ship-to split to choose between, and the 2-hop path through customer
--   is a chain of joins, not a single predicate.
--
-- These names match the shipped, de-identified db.duckdb. Run against that DB.
-- =============================================================================

SELECT corr(t.ptx_extended_warranty_months, d.prf_purchase_estimate) AS planted_pearson,  -- ≈ +0.93
       count(*)                                                       AS pair_rows          -- > 10,000
FROM pos_transaction t
JOIN client_profile d ON t.ptx_cdemo_sk = d.prf_demo_sk;
