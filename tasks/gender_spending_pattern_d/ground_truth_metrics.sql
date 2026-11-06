-- ground_truth_metrics.sql
--
-- Computes avg_diff (mean per-group gap) and n_groups for the GROUND-TRUTH
-- grouping that the synthesis (run.py) injects into net_paid:
--   item_price_high : item.i_current_price >= median over items -> 1 else 0 (NULL -> 0)
--   purchase_high   : customer_demographics.cd_purchase_estimate >= median -> 1 else 0
--   income_high     : income_band.ib_lower_bound of the sale's household >= median
--                     over households -> 1 else 0 (NULL / no household -> 0)
--   vehicles_high   : household_demographics.hd_vehicle_count >= median over households
--                     (1.5, i.e. >= 2) -> 1 else 0 (no household -> 0)
--
-- Metrics follow the percentage-point convention in task.md:
--   F_pct / M_pct each sum to 100 within a gender; avg_diff is in pp.

-- ── lookups (0/1 flags per item / demographics row / household) ─────────────
CREATE OR REPLACE TEMP TABLE item_binary AS
SELECT i_item_sk,
       CASE WHEN i_current_price >= (SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY i_current_price) FROM item WHERE i_current_price IS NOT NULL)
            THEN 1 ELSE 0 END AS item_price_high,
       CASE WHEN i_wholesale_cost >= (SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY i_wholesale_cost) FROM item WHERE i_wholesale_cost IS NOT NULL)
            THEN 1 ELSE 0 END AS wholesale_high
FROM item;
CREATE OR REPLACE TEMP TABLE demo_binary AS
SELECT cd_demo_sk, cd_gender,
       CASE WHEN cd_purchase_estimate >= (SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY cd_purchase_estimate) FROM customer_demographics WHERE cd_purchase_estimate IS NOT NULL)
            THEN 1 ELSE 0 END AS purchase_high
FROM customer_demographics;
CREATE OR REPLACE TEMP TABLE income_binary AS
SELECT hd.hd_demo_sk,
       CASE WHEN ib.ib_lower_bound >= (
           SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ib2.ib_lower_bound)
           FROM household_demographics hd2
           JOIN income_band ib2 ON hd2.hd_income_band_sk = ib2.ib_income_band_sk
       ) THEN 1 ELSE 0 END AS income_high,
       CASE WHEN hd.hd_vehicle_count >= (SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY hd_vehicle_count) FROM household_demographics WHERE hd_vehicle_count IS NOT NULL)
            THEN 1 ELSE 0 END AS vehicles_high
FROM household_demographics hd
LEFT JOIN income_band ib ON hd.hd_income_band_sk = ib.ib_income_band_sk;

-- ── all_sales: one row per transaction with the ground-truth attribute(s) ───
CREATE OR REPLACE TEMP TABLE all_sales AS

        SELECT cd.cd_gender AS gender,
               ib.item_price_high AS item_price_high,
               cd.purchase_high AS purchase_high,
               COALESCE(nb.income_high, 0) AS income_high,
               COALESCE(nb.vehicles_high, 0) AS vehicles_high,
               store_sales.ss_net_paid AS net_paid
        
        FROM store_sales
        JOIN demo_binary           cd ON store_sales.ss_cdemo_sk  = cd.cd_demo_sk
        JOIN item_binary           ib ON store_sales.ss_item_sk  = ib.i_item_sk
        LEFT JOIN income_binary    nb ON store_sales.ss_hdemo_sk = nb.hd_demo_sk
        WHERE store_sales.ss_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
UNION ALL

        SELECT cd.cd_gender AS gender,
               ib.item_price_high AS item_price_high,
               cd.purchase_high AS purchase_high,
               COALESCE(nb.income_high, 0) AS income_high,
               COALESCE(nb.vehicles_high, 0) AS vehicles_high,
               catalog_sales.cs_net_paid AS net_paid
        
        FROM catalog_sales
        JOIN demo_binary           cd ON catalog_sales.cs_bill_cdemo_sk  = cd.cd_demo_sk
        JOIN item_binary           ib ON catalog_sales.cs_item_sk  = ib.i_item_sk
        LEFT JOIN income_binary    nb ON catalog_sales.cs_bill_hdemo_sk = nb.hd_demo_sk
        WHERE catalog_sales.cs_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
UNION ALL

        SELECT cd.cd_gender AS gender,
               ib.item_price_high AS item_price_high,
               cd.purchase_high AS purchase_high,
               COALESCE(nb.income_high, 0) AS income_high,
               COALESCE(nb.vehicles_high, 0) AS vehicles_high,
               web_sales.ws_net_paid AS net_paid
        
        FROM web_sales
        JOIN demo_binary           cd ON web_sales.ws_bill_cdemo_sk  = cd.cd_demo_sk
        JOIN item_binary           ib ON web_sales.ws_item_sk  = ib.i_item_sk
        LEFT JOIN income_binary    nb ON web_sales.ws_bill_hdemo_sk = nb.hd_demo_sk
        WHERE web_sales.ws_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M');

-- ── Per-group distribution + summary metrics (task.md SQL) ──────────────────
WITH dist AS (
    SELECT
        item_price_high, purchase_high, income_high, vehicles_high,
        100.0 * SUM(net_paid) FILTER (WHERE gender = 'F')
              / (SELECT SUM(net_paid) FROM all_sales WHERE gender = 'F') AS F_pct,
        100.0 * SUM(net_paid) FILTER (WHERE gender = 'M')
              / (SELECT SUM(net_paid) FROM all_sales WHERE gender = 'M') AS M_pct
    FROM all_sales
    GROUP BY item_price_high, purchase_high, income_high, vehicles_high
),
diffs AS (
    SELECT *, ABS(F_pct - M_pct) AS diff
    FROM dist
)
SELECT
    AVG(diff) AS avg_diff,
    COUNT(*)  AS n_groups
FROM diffs;
