-- Ground truth: habitual_returner label per customer
--
-- A customer is labeled habitual_returner = 1 if their activity history
-- contains the single chain  r1 -> s2 -> r2  of three events spanning two
-- retail channels:
--
--     r1  store return      (channel = store)
--     s2  web purchase       ┐ same-channel buy->return pair
--     r2  web return         ┘ (channel = web)
--
-- Each consecutive pair is linked by an equality on an id and a strict
-- temporal ordering on the event dates (date_sk is monotonic with calendar
-- date in TPC-DS, one date_sk per day); the first hop is additionally bounded
-- by a 10-day window:
--
--   (r1, s2):  same customer            sr_customer_sk = ws_bill_customer_sk
--              and r1 before s2          sr_returned_date_sk < ws_sold_date_sk
--              and s2 within 10 days     ws_sold_date_sk - sr_returned_date_sk <= 10
--
--   (s2, r2):  native buy->return link  ws_order_number = wr_order_number
--              and s2 before r2          ws_sold_date_sk < wr_returned_date_sk
--
-- The cross-channel hop (r1->s2) is joined on the customer; the within-web
-- hop (s2->r2) is joined on the native order key, so r2 is a return of the
-- customer's own web order. (In TPC-DS web_returns, wr_refunded_customer_sk /
-- wr_returning_customer_sk equal the web buyer in only ~0.6% of returns, so the
-- order key -- not a customer column -- is what ties r2 to the customer.)
-- There is no category constraint.
--
-- v2_v1: habitual_returner_discovery_v2 with a 3-event chain (store return ->
-- web purchase -> web return) instead of v2's 4-event chain, plus the 10-day
-- window, chosen so the positive share is ~25% at sf20 (without the window this
-- chain labels 91-94% of customers at sf20/40).
--
-- Positive labels (share of all customers, measured 2026-10-31):
--   sf1 0.6%, sf2 1.1%, sf5 1.8%, sf10 2.2%, sf20 25.7%, sf40 20.9%.

WITH habitual AS (
    SELECT DISTINCT r1.sr_customer_sk AS customer_sk
    FROM store_returns   r1
    JOIN web_sales       s2 ON r1.sr_customer_sk           = s2.ws_bill_customer_sk
                           AND r1.sr_returned_date_sk       < s2.ws_sold_date_sk
                           AND s2.ws_sold_date_sk - r1.sr_returned_date_sk <= 10
    JOIN web_returns     r2 ON s2.ws_order_number          = r2.wr_order_number
                           AND s2.ws_sold_date_sk           < r2.wr_returned_date_sk
)

SELECT c.c_customer_sk                                    AS customer_sk,
       CASE WHEN h.customer_sk IS NOT NULL THEN 1
            ELSE 0
       END                                                AS habitual_returner
FROM customer    c
LEFT JOIN habitual h ON c.c_customer_sk = h.customer_sk
ORDER BY customer_sk
