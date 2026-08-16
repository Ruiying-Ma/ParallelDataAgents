-- ground_truth_metrics.sql
--
-- Computes max_diff and TV (Total Variation distance) for the GROUND-TRUTH
-- 3-attribute grouping that the synthesis (run.py) injects into net_paid:
--   d_weekend_bin   : date_dim.d_weekend = 'Y' -> 1 else 0
--   item_price_high : item.i_current_price >= median -> 1 else 0
--   channel_online  : catalog_sales / web_sales -> 1, store_sales -> 0
--
-- Metrics follow the percentage-point convention in task.md:
--   F_pct / M_pct each sum to 100 within a gender; max_diff and TV are in pp.

-- ── item_price_high lookup (median split on i_current_price) ────────────────
CREATE OR REPLACE TEMP TABLE item_binary AS
SELECT i_item_sk,
       CASE WHEN i_current_price >= (
           SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY i_current_price)
           FROM item WHERE i_current_price IS NOT NULL
       ) THEN 1 ELSE 0 END AS item_price_high
FROM item;

-- ── all_sales: one row per transaction with the 3 ground-truth attributes ───
CREATE OR REPLACE TEMP TABLE all_sales AS
SELECT cd.cd_gender                                AS gender,
       CASE WHEN dd.d_weekend='Y' THEN 1 ELSE 0 END AS d_weekend_bin,
       ib.item_price_high,
       0                                           AS channel_online,
       store_sales.ss_net_paid                     AS net_paid
FROM store_sales
JOIN customer_demographics cd ON store_sales.ss_cdemo_sk = cd.cd_demo_sk
JOIN date_dim              dd ON store_sales.ss_sold_date_sk = dd.d_date_sk
JOIN item_binary           ib ON store_sales.ss_item_sk = ib.i_item_sk
WHERE store_sales.ss_net_paid IS NOT NULL AND cd.cd_gender IN ('F','M')
UNION ALL
SELECT cd.cd_gender,
       CASE WHEN dd.d_weekend='Y' THEN 1 ELSE 0 END,
       ib.item_price_high,
       1,
       catalog_sales.cs_net_paid
FROM catalog_sales
JOIN customer_demographics cd ON catalog_sales.cs_bill_cdemo_sk = cd.cd_demo_sk
JOIN date_dim              dd ON catalog_sales.cs_sold_date_sk = dd.d_date_sk
JOIN item_binary           ib ON catalog_sales.cs_item_sk = ib.i_item_sk
WHERE catalog_sales.cs_net_paid IS NOT NULL AND cd.cd_gender IN ('F','M')
UNION ALL
SELECT cd.cd_gender,
       CASE WHEN dd.d_weekend='Y' THEN 1 ELSE 0 END,
       ib.item_price_high,
       1,
       web_sales.ws_net_paid
FROM web_sales
JOIN customer_demographics cd ON web_sales.ws_bill_cdemo_sk = cd.cd_demo_sk
JOIN date_dim              dd ON web_sales.ws_sold_date_sk = dd.d_date_sk
JOIN item_binary           ib ON web_sales.ws_item_sk = ib.i_item_sk
WHERE web_sales.ws_net_paid IS NOT NULL AND cd.cd_gender IN ('F','M');

-- ── Per-group distribution + summary metrics (task.md SQL) ──────────────────
WITH dist AS (
    SELECT
        channel_online, item_price_high, d_weekend_bin,
        100.0 * SUM(net_paid) FILTER (WHERE gender = 'F')
              / (SELECT SUM(net_paid) FROM all_sales WHERE gender = 'F') AS F_pct,
        100.0 * SUM(net_paid) FILTER (WHERE gender = 'M')
              / (SELECT SUM(net_paid) FROM all_sales WHERE gender = 'M') AS M_pct
    FROM all_sales
    GROUP BY channel_online, item_price_high, d_weekend_bin
),
diffs AS (
    SELECT *, ABS(F_pct - M_pct) AS diff
    FROM dist
)
SELECT
    'channel_online, item_price_high, d_weekend_bin' AS group_by_attrs,
    MAX(diff)       AS max_diff,
    0.5 * SUM(diff) AS TV
FROM diffs;
