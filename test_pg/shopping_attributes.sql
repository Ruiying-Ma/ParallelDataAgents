-- Shopping pattern found from observed warehouse data:
--   1. Sales channel: store (1) versus catalog/web (0).
--   2. Item current price: i_current_price <= 4.17 (1) versus > 4.17 (0).
--
-- The price cutoff was selected from the observed cent-level item-price
-- distribution around its median. Together, these attributes distinguish
-- low-price in-store spending from the other channel/price combinations.
WITH all_sales AS (
    SELECT
        cd.cd_gender AS gender,
        ss.ss_net_paid AS net_paid,
        1 AS store_channel,
        CASE WHEN i.i_current_price <= 4.17 THEN 1 ELSE 0 END AS affordable_item
    FROM store_sales AS ss
    JOIN customer_demographics AS cd
      ON cd.cd_demo_sk = ss.ss_cdemo_sk
    JOIN item AS i
      ON i.i_item_sk = ss.ss_item_sk
    WHERE cd.cd_gender IN ('F', 'M')
      AND ss.ss_net_paid IS NOT NULL

    UNION ALL

    SELECT
        cd.cd_gender AS gender,
        cs.cs_net_paid AS net_paid,
        0 AS store_channel,
        CASE WHEN i.i_current_price <= 4.17 THEN 1 ELSE 0 END AS affordable_item
    FROM catalog_sales AS cs
    JOIN customer_demographics AS cd
      ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
    JOIN item AS i
      ON i.i_item_sk = cs.cs_item_sk
    WHERE cd.cd_gender IN ('F', 'M')
      AND cs.cs_net_paid IS NOT NULL

    UNION ALL

    SELECT
        cd.cd_gender AS gender,
        ws.ws_net_paid AS net_paid,
        0 AS store_channel,
        CASE WHEN i.i_current_price <= 4.17 THEN 1 ELSE 0 END AS affordable_item
    FROM web_sales AS ws
    JOIN customer_demographics AS cd
      ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
    JOIN item AS i
      ON i.i_item_sk = ws.ws_item_sk
    WHERE cd.cd_gender IN ('F', 'M')
      AND ws.ws_net_paid IS NOT NULL
),
-- metrics_template.sql: mean per-group absolute gap in percentage points.
dist AS (
    SELECT
        store_channel,
        affordable_item,
        100.0 * SUM(net_paid) FILTER (WHERE gender = 'F')
              / (SELECT SUM(net_paid) FROM all_sales WHERE gender = 'F') AS F_pct,
        100.0 * SUM(net_paid) FILTER (WHERE gender = 'M')
              / (SELECT SUM(net_paid) FROM all_sales WHERE gender = 'M') AS M_pct
    FROM all_sales
    GROUP BY store_channel, affordable_item
),
diffs AS (
    SELECT *, ABS(F_pct - M_pct) AS diff
    FROM dist
)
SELECT
    AVG(diff) AS avg_diff
FROM diffs;
