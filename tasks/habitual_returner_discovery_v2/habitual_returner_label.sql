-- Ground truth: habitual_returner label per customer
--
-- A customer is labeled habitual_returner = 1 if their activity history
-- contains the single chain  r1 -> s2 -> r2 -> s3  of four events spanning
-- three different retail channels:
--
--     r1  store return     (channel = store)
--     s2  catalog purchase  ┐ same-channel buy->return pair
--     r2  catalog return    ┘ (channel = catalog)
--     s3  web purchase      (channel = web)
--
-- Each consecutive pair is linked by EXACTLY two join predicates: an
-- equality on an id, and a strict temporal ordering on the event dates
-- (date_sk is monotonic with calendar date in TPC-DS):
--
--   (r1, s2):  same customer            sr_customer_sk = cs_bill_customer_sk
--              and r1 before s2          sr_returned_date_sk < cs_sold_date_sk
--
--   (s2, r2):  native buy->return link  cs_order_number = cr_order_number
--              and s2 before r2          cs_sold_date_sk < cr_returned_date_sk
--
--   (r2, s3):  same customer            cr_refunded_customer_sk = ws_bill_customer_sk
--              and r2 before s3          cr_returned_date_sk < ws_sold_date_sk
--
-- The cross-channel hops (r1->s2 and r2->s3) are joined on the customer; the
-- within-catalog hop (s2->r2) is joined on the native order key, so all four
-- events belong to the same customer. There is no category constraint.
--
-- v2: the r2 -> s3 hop uses cr_refunded_customer_sk (the customer refunded,
-- = the catalog buyer cs_bill_customer_sk in 100% of TPC-DS catalog returns)
-- instead of habitual_returner_discovery's cr_returning_customer_sk (= the buyer
-- in only ~9% of returns), so the whole chain is one customer's own activity.
--
-- Data at sf=1 yields ~6.1% positive labels (sf=10: ~25.1%).

WITH habitual AS (
    SELECT DISTINCT r1.sr_customer_sk AS customer_sk
    FROM store_returns   r1
    JOIN catalog_sales   s2 ON r1.sr_customer_sk          = s2.cs_bill_customer_sk
                           AND r1.sr_returned_date_sk      < s2.cs_sold_date_sk
    JOIN catalog_returns r2 ON s2.cs_order_number          = r2.cr_order_number
                           AND s2.cs_sold_date_sk           < r2.cr_returned_date_sk
    JOIN web_sales       s3 ON r2.cr_refunded_customer_sk  = s3.ws_bill_customer_sk
                           AND r2.cr_returned_date_sk       < s3.ws_sold_date_sk
)

SELECT c.c_customer_sk                                    AS customer_sk,
       CASE WHEN h.customer_sk IS NOT NULL THEN 1
            ELSE 0
       END                                                AS habitual_returner
FROM customer    c
LEFT JOIN habitual h ON c.c_customer_sk = h.customer_sk
ORDER BY customer_sk
