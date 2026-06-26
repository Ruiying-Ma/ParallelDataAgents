-- =============================================================================
-- GROUND TRUTH — correlated_pairs task
-- =============================================================================
-- Injected pair (the intended answer):
--     product.prd_warranty_months   ~   income_tier.inc_upper_bound
--
-- (Original TPC-DS names before de-identification:
--      item.i_warranty_months       ~   income_band.ib_upper_bound)
--
-- How they are correlated:
--   prd_warranty_months was synthesized from the SALES-WEIGHTED AVERAGE of the
--   household income band recorded ON EACH SALE of the item, reached by the
--   SALE-TIME demographic path (3 joins / 4 tables):
--
--       product → pos_transaction → household_profile → income_tier
--                 (ptx_hdemo_sk)     (hh_income_band_sk)
--
--   Relationship is linear + Gaussian noise tuned to Pearson ≈ 0.90.
--   Exactly one column is aggregated (AVG over inc_upper_bound); warranty is raw.
--   The correlation grain is one row per item (prd_item_sk), > 10,000 distinct.
--
-- These names match the shipped, de-identified db.duckdb. Run against that DB.
-- =============================================================================

-- The per-item average buyer income (the one aggregated side) is computed ONCE
-- in the CTE, then reused for both the planted correlation and the distinct-
-- entity count, so the join + GROUP BY runs a single time.
WITH item_inc AS (
    SELECT ss.ptx_item_sk          AS item_sk,
           AVG(ib.inc_upper_bound) AS avg_inc          -- the one aggregated column
    FROM pos_transaction ss
    JOIN household_profile hd ON ss.ptx_hdemo_sk      = hd.hh_demo_sk
    JOIN income_tier       ib ON hd.hh_income_band_sk = ib.inc_income_band_sk
    GROUP BY ss.ptx_item_sk                            -- grain: one row per item
)
SELECT corr(i.prd_warranty_months, s.avg_inc) AS planted_pearson,  -- expected ≈ +0.90
       count(*)                               AS distinct_items     -- > 10,000
FROM product i
JOIN item_inc s ON i.prd_item_sk = s.item_sk;
