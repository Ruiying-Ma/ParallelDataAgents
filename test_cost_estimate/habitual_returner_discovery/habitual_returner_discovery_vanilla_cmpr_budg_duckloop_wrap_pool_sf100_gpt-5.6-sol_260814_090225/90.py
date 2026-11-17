import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='16GB', threads=6)
con.execute("""
WITH
store_return_events AS MATERIALIZED (
    SELECT DISTINCT sr.sr_customer_sk AS customer_sk,
                    sr.sr_returned_date_sk AS returned_date_sk
    FROM store_returns sr
    JOIN habitual_returner_labels l
      ON sr.sr_customer_sk = l.customer_sk
    WHERE sr.sr_customer_sk IS NOT NULL
      AND sr.sr_returned_date_sk IS NOT NULL
),
catalog_sale_events AS MATERIALIZED (
    SELECT DISTINCT cs.cs_bill_customer_sk AS customer_sk,
                    cs.cs_order_number AS order_number,
                    cs.cs_sold_date_sk AS sold_date_sk
    FROM catalog_sales cs
    WHERE cs.cs_bill_customer_sk IS NOT NULL
      AND cs.cs_order_number IS NOT NULL
      AND cs.cs_sold_date_sk IS NOT NULL
),
store_to_catalog AS MATERIALIZED (
    SELECT DISTINCT sr.customer_sk,
                    cs.order_number,
                    cs.sold_date_sk
    FROM store_return_events sr
    JOIN catalog_sale_events cs
      ON sr.customer_sk = cs.customer_sk
     AND sr.returned_date_sk < cs.sold_date_sk
),
catalog_return_events AS MATERIALIZED (
    SELECT DISTINCT cr.cr_order_number AS order_number,
                    cr.cr_returning_customer_sk AS customer_sk,
                    cr.cr_returned_date_sk AS returned_date_sk
    FROM catalog_returns cr
    WHERE cr.cr_order_number IS NOT NULL
      AND cr.cr_returning_customer_sk IS NOT NULL
      AND cr.cr_returned_date_sk IS NOT NULL
),
through_catalog_return AS MATERIALIZED (
    SELECT DISTINCT path.customer_sk AS matched_customer_sk,
                    cr.customer_sk AS returning_customer_sk,
                    cr.returned_date_sk
    FROM store_to_catalog path
    JOIN catalog_return_events cr
      ON path.order_number = cr.order_number
     AND path.sold_date_sk < cr.returned_date_sk
),
web_sale_events AS MATERIALIZED (
    SELECT DISTINCT ws.ws_bill_customer_sk AS customer_sk,
                    ws.ws_sold_date_sk AS sold_date_sk
    FROM web_sales ws
    WHERE ws.ws_bill_customer_sk IS NOT NULL
      AND ws.ws_sold_date_sk IS NOT NULL
),
matched AS (
    SELECT DISTINCT path.matched_customer_sk AS customer_sk
    FROM through_catalog_return path
    JOIN web_sale_events ws
      ON path.returning_customer_sk = ws.customer_sk
     AND path.returned_date_sk < ws.sold_date_sk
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
