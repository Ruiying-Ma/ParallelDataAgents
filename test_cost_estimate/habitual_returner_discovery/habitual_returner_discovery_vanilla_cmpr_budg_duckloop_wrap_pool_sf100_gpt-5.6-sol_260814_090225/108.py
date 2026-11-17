import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='20GB', threads=6)
con.execute("""
WITH matched AS (
    SELECT l.customer_sk
    FROM habitual_returner_labels l
    WHERE EXISTS (
        SELECT 1
        FROM store_returns sr
        WHERE sr.sr_customer_sk = l.customer_sk
          AND EXISTS (
              SELECT 1
              FROM catalog_sales cs
              WHERE sr.sr_customer_sk = cs.cs_bill_customer_sk
                AND sr.sr_returned_date_sk < cs.cs_sold_date_sk
                AND EXISTS (
                    SELECT 1
                    FROM catalog_returns cr
                    WHERE cs.cs_order_number = cr.cr_order_number
                      AND cs.cs_sold_date_sk < cr.cr_returned_date_sk
                      AND EXISTS (
                          SELECT 1
                          FROM web_sales ws
                          WHERE cr.cr_returning_customer_sk = ws.ws_bill_customer_sk
                            AND cr.cr_returned_date_sk < ws.ws_sold_date_sk
                      )
                )
          )
    )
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
