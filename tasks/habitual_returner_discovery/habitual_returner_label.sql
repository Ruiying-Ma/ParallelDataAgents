-- Ground truth: habitual_returner label per customer
--
-- A customer is labeled habitual_returner = 1 if they completed a chain of
-- exactly 3 buy-return pairs covering ALL THREE retail channels (store, web,
-- catalog), where:
--
--   (a) Each pair uses the native same-channel link:
--         Store pair  : ss_ticket_number = sr_ticket_number AND ss_item_sk = sr_item_sk
--         Web pair    : ws_order_number  = wr_order_number
--         Catalog pair: cs_order_number  = cr_order_number
--
--   (b) All items across the three pairs belong to the same i_category
--       ("similar products" = same product category, e.g. "Women", "Electronics").
--
--   (c) The three pairs appear in strict temporal order:
--         return_1 < buy_2 < return_2 < buy_3 < return_3
--       (no constraint on buy_1 relative to other pairs).
--
--   (d) The channel ordering of the three pairs can be any of the 6
--       permutations of {store, web, catalog}. A customer is labeled 1 if
--       ANY permutation is satisfied.
--
-- Data at sf=1 yields ~2% positive labels.

WITH
-- Native buy-return pairs, one row per matched (buy, return) transaction
store_pairs AS (
    SELECT ss.ss_customer_sk        AS customer_sk,
           i.i_category             AS category,
           ss.ss_sold_date_sk       AS buy_date_sk,
           sr.sr_returned_date_sk   AS ret_date_sk
    FROM store_sales    ss
    JOIN store_returns  sr ON ss.ss_ticket_number = sr.sr_ticket_number
                           AND ss.ss_item_sk      = sr.sr_item_sk
                           AND ss.ss_customer_sk  = sr.sr_customer_sk
    JOIN item           i  ON ss.ss_item_sk       = i.i_item_sk
    WHERE i.i_category IS NOT NULL
),
web_pairs AS (
    SELECT ws.ws_bill_customer_sk   AS customer_sk,
           i.i_category             AS category,
           ws.ws_sold_date_sk       AS buy_date_sk,
           wr.wr_returned_date_sk   AS ret_date_sk
    FROM web_sales      ws
    JOIN web_returns    wr ON ws.ws_order_number  = wr.wr_order_number
    JOIN item           i  ON ws.ws_item_sk       = i.i_item_sk
    WHERE i.i_category IS NOT NULL
),
catalog_pairs AS (
    SELECT cs.cs_bill_customer_sk   AS customer_sk,
           i.i_category             AS category,
           cs.cs_sold_date_sk       AS buy_date_sk,
           cr.cr_returned_date_sk   AS ret_date_sk
    FROM catalog_sales  cs
    JOIN catalog_returns cr ON cs.cs_order_number = cr.cr_order_number
    JOIN item            i  ON cs.cs_item_sk      = i.i_item_sk
    WHERE i.i_category IS NOT NULL
),

-- All 6 permutations of (store, web, catalog) pair ordering.
-- Temporal constraint: ret_1 < buy_2 < ret_2 < buy_3 < ret_3 (strict).
-- Same customer and same i_category across all three pairs.
habitual AS (
    -- Permutation 1: store -> web -> catalog
    SELECT DISTINCT p1.customer_sk
    FROM store_pairs   p1
    JOIN date_dim      r1 ON p1.ret_date_sk  = r1.d_date_sk
    JOIN web_pairs     p2 ON p1.customer_sk  = p2.customer_sk AND p1.category = p2.category
    JOIN date_dim      b2 ON p2.buy_date_sk  = b2.d_date_sk  AND b2.d_date   > r1.d_date
    JOIN date_dim      r2 ON p2.ret_date_sk  = r2.d_date_sk  AND r2.d_date   > b2.d_date
    JOIN catalog_pairs p3 ON p1.customer_sk  = p3.customer_sk AND p1.category = p3.category
    JOIN date_dim      b3 ON p3.buy_date_sk  = b3.d_date_sk  AND b3.d_date   > r2.d_date
    JOIN date_dim      r3 ON p3.ret_date_sk  = r3.d_date_sk  AND r3.d_date   > b3.d_date

    UNION

    -- Permutation 2: store -> catalog -> web
    SELECT DISTINCT p1.customer_sk
    FROM store_pairs   p1
    JOIN date_dim      r1 ON p1.ret_date_sk  = r1.d_date_sk
    JOIN catalog_pairs p2 ON p1.customer_sk  = p2.customer_sk AND p1.category = p2.category
    JOIN date_dim      b2 ON p2.buy_date_sk  = b2.d_date_sk  AND b2.d_date   > r1.d_date
    JOIN date_dim      r2 ON p2.ret_date_sk  = r2.d_date_sk  AND r2.d_date   > b2.d_date
    JOIN web_pairs     p3 ON p1.customer_sk  = p3.customer_sk AND p1.category = p3.category
    JOIN date_dim      b3 ON p3.buy_date_sk  = b3.d_date_sk  AND b3.d_date   > r2.d_date
    JOIN date_dim      r3 ON p3.ret_date_sk  = r3.d_date_sk  AND r3.d_date   > b3.d_date

    UNION

    -- Permutation 3: web -> store -> catalog
    SELECT DISTINCT p1.customer_sk
    FROM web_pairs     p1
    JOIN date_dim      r1 ON p1.ret_date_sk  = r1.d_date_sk
    JOIN store_pairs   p2 ON p1.customer_sk  = p2.customer_sk AND p1.category = p2.category
    JOIN date_dim      b2 ON p2.buy_date_sk  = b2.d_date_sk  AND b2.d_date   > r1.d_date
    JOIN date_dim      r2 ON p2.ret_date_sk  = r2.d_date_sk  AND r2.d_date   > b2.d_date
    JOIN catalog_pairs p3 ON p1.customer_sk  = p3.customer_sk AND p1.category = p3.category
    JOIN date_dim      b3 ON p3.buy_date_sk  = b3.d_date_sk  AND b3.d_date   > r2.d_date
    JOIN date_dim      r3 ON p3.ret_date_sk  = r3.d_date_sk  AND r3.d_date   > b3.d_date

    UNION

    -- Permutation 4: web -> catalog -> store
    SELECT DISTINCT p1.customer_sk
    FROM web_pairs     p1
    JOIN date_dim      r1 ON p1.ret_date_sk  = r1.d_date_sk
    JOIN catalog_pairs p2 ON p1.customer_sk  = p2.customer_sk AND p1.category = p2.category
    JOIN date_dim      b2 ON p2.buy_date_sk  = b2.d_date_sk  AND b2.d_date   > r1.d_date
    JOIN date_dim      r2 ON p2.ret_date_sk  = r2.d_date_sk  AND r2.d_date   > b2.d_date
    JOIN store_pairs   p3 ON p1.customer_sk  = p3.customer_sk AND p1.category = p3.category
    JOIN date_dim      b3 ON p3.buy_date_sk  = b3.d_date_sk  AND b3.d_date   > r2.d_date
    JOIN date_dim      r3 ON p3.ret_date_sk  = r3.d_date_sk  AND r3.d_date   > b3.d_date

    UNION

    -- Permutation 5: catalog -> store -> web
    SELECT DISTINCT p1.customer_sk
    FROM catalog_pairs p1
    JOIN date_dim      r1 ON p1.ret_date_sk  = r1.d_date_sk
    JOIN store_pairs   p2 ON p1.customer_sk  = p2.customer_sk AND p1.category = p2.category
    JOIN date_dim      b2 ON p2.buy_date_sk  = b2.d_date_sk  AND b2.d_date   > r1.d_date
    JOIN date_dim      r2 ON p2.ret_date_sk  = r2.d_date_sk  AND r2.d_date   > b2.d_date
    JOIN web_pairs     p3 ON p1.customer_sk  = p3.customer_sk AND p1.category = p3.category
    JOIN date_dim      b3 ON p3.buy_date_sk  = b3.d_date_sk  AND b3.d_date   > r2.d_date
    JOIN date_dim      r3 ON p3.ret_date_sk  = r3.d_date_sk  AND r3.d_date   > b3.d_date

    UNION

    -- Permutation 6: catalog -> web -> store
    SELECT DISTINCT p1.customer_sk
    FROM catalog_pairs p1
    JOIN date_dim      r1 ON p1.ret_date_sk  = r1.d_date_sk
    JOIN web_pairs     p2 ON p1.customer_sk  = p2.customer_sk AND p1.category = p2.category
    JOIN date_dim      b2 ON p2.buy_date_sk  = b2.d_date_sk  AND b2.d_date   > r1.d_date
    JOIN date_dim      r2 ON p2.ret_date_sk  = r2.d_date_sk  AND r2.d_date   > b2.d_date
    JOIN store_pairs   p3 ON p1.customer_sk  = p3.customer_sk AND p1.category = p3.category
    JOIN date_dim      b3 ON p3.buy_date_sk  = b3.d_date_sk  AND b3.d_date   > r2.d_date
    JOIN date_dim      r3 ON p3.ret_date_sk  = r3.d_date_sk  AND r3.d_date   > b3.d_date
)

SELECT c.c_customer_sk                                    AS customer_sk,
       CASE WHEN h.customer_sk IS NOT NULL THEN 1
            ELSE 0
       END                                                AS habitual_returner
FROM customer    c
LEFT JOIN habitual h ON c.c_customer_sk = h.customer_sk
ORDER BY customer_sk
