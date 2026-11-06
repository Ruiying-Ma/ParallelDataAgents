-- =============================================================================
-- GROUND TRUTH — correlated_pairs_v2 task  (CORDS pairing model)
-- =============================================================================
-- A candidate is a triple (a1, a2, P): two RAW native columns and a pairing rule
-- P. The injected answer is:
--
--     a1 = pos_transaction.ptx_extended_warranty_months
--     a2 = client.cli_age
--     P  = pos_transaction.ptx_customer_sk = client.cli_customer_sk   (single FK->PK)
--
-- (Original TPC-DS names before de-identification:
--      store_sales.ss_extended_warranty_months  ~  customer.c_age  (c_age = 2003 - c_birth_year, replacing c_birth_year in place)
--      via  store_sales.ss_customer_sk = customer.c_customer_sk)
--
-- How they are correlated:
--   ptx_extended_warranty_months (0..36 months, the same injected column as in
--   correlated_pairs) was synthesized from the buying customer's age, reached
--   by the sale's single customer FK, plus Gaussian noise tuned to |Pearson| ≈ 0.93
--   (positive: older customers buy longer warranties). Both columns are raw; the
--   correlation grain is one row per store sale (>> 10,000 value-pairs).
--   correlated_pairs' former driver (client_profile.prf_purchase_estimate) is ~0 here.
--
-- These names match the shipped, de-identified db.duckdb. Run against that DB.
-- =============================================================================

SELECT corr(t.ptx_extended_warranty_months, c.cli_age) AS planted_pearson,  -- ≈ +0.93
       count(*)                                                AS pair_rows          -- > 10,000
FROM pos_transaction t
JOIN client c ON t.ptx_customer_sk = c.cli_customer_sk
WHERE t.ptx_extended_warranty_months IS NOT NULL AND c.cli_age IS NOT NULL;
