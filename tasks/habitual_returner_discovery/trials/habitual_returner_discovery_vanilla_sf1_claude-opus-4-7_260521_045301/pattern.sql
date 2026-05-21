-- pattern.sql
-- Discovered by pattern_search.py
--
-- A habitual returner is a customer who has had at least one purchase in
-- each of the three sales channels returned (the customer's store_sales
-- ticket has a matching store_returns row, the customer's catalog_sales
-- order has a matching catalog_returns row, and the customer's web_sales
-- order has a matching web_returns row).  The join path expresses each
-- channel's "purchase-was-returned" link explicitly.
--
-- Each EXISTS(...) is one chain step; their conjunction is the final
-- pattern.

WITH matches AS (
    SELECT DISTINCT c.c_customer_sk
    FROM customer c
    WHERE EXISTS (
        -- store: customer's ticket was returned
        SELECT 1
        FROM store_sales ss
        JOIN store_returns sr
          ON sr.sr_ticket_number = ss.ss_ticket_number
        WHERE ss.ss_customer_sk = c.c_customer_sk
    )
    AND EXISTS (
        -- catalog: customer's order was returned
        SELECT 1
        FROM catalog_sales cs
        JOIN catalog_returns cr
          ON cr.cr_order_number = cs.cs_order_number
        WHERE cs.cs_bill_customer_sk = c.c_customer_sk
    )
    AND EXISTS (
        -- web: customer's order was returned
        SELECT 1
        FROM web_sales ws
        JOIN web_returns wr
          ON wr.wr_order_number = ws.ws_order_number
        WHERE ws.ws_bill_customer_sk = c.c_customer_sk
    )
)
SELECT
  c.c_customer_sk,
  CASE WHEN m.c_customer_sk IS NOT NULL THEN 1 ELSE 0 END
    AS predicted_habitual_returner
FROM customer c
LEFT JOIN matches m ON m.c_customer_sk = c.c_customer_sk;
