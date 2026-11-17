import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='12GB', threads=4)
con.execute("""
WITH
store_return_events AS MATERIALIZED (
    SELECT sr_customer_sk AS customer_sk,
           min(sr_returned_date_sk) AS returned_date_sk
    FROM store_returns
    WHERE sr_customer_sk IS NOT NULL AND sr_returned_date_sk IS NOT NULL
    GROUP BY sr_customer_sk
),
catalog_sale_events AS MATERIALIZED (
    SELECT cs_bill_customer_sk AS customer_sk,
           cs_order_number AS order_number,
           min(cs_sold_date_sk) AS sold_date_sk
    FROM catalog_sales
    WHERE cs_bill_customer_sk IS NOT NULL
      AND cs_order_number IS NOT NULL
      AND cs_sold_date_sk IS NOT NULL
    GROUP BY cs_bill_customer_sk, cs_order_number
),
catalog_return_events AS MATERIALIZED (
    SELECT cr_order_number AS order_number,
           cr_returning_customer_sk AS customer_sk,
           min(cr_returned_date_sk) AS returned_date_sk
    FROM catalog_returns
    WHERE cr_order_number IS NOT NULL
      AND cr_returning_customer_sk IS NOT NULL
      AND cr_returned_date_sk IS NOT NULL
    GROUP BY cr_order_number, cr_returning_customer_sk
),
web_sale_events AS MATERIALIZED (
    SELECT ws_bill_customer_sk AS customer_sk,
           max(ws_sold_date_sk) AS sold_date_sk
    FROM web_sales
    WHERE ws_bill_customer_sk IS NOT NULL AND ws_sold_date_sk IS NOT NULL
    GROUP BY ws_bill_customer_sk
),
matched AS (
    SELECT DISTINCT sr.customer_sk
    FROM store_return_events sr
    JOIN catalog_sale_events cs
      ON sr.customer_sk = cs.customer_sk
     AND sr.returned_date_sk < cs.sold_date_sk
    JOIN catalog_return_events cr
      ON cs.order_number = cr.order_number
     AND cs.sold_date_sk < cr.returned_date_sk
    JOIN web_sale_events ws
      ON cr.customer_sk = ws.customer_sk
     AND cr.returned_date_sk < ws.sold_date_sk
)
SELECT
    count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE
        / (SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner = 1)
        AS coverage,
    avg(l.habitual_returner)::DOUBLE AS purity,
    count(*) AS matched_customers
FROM matched m
JOIN habitual_returner_labels l USING (customer_sk)
""")
