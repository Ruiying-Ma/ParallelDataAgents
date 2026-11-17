import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='8GB', threads=4)
con.execute("""
WITH matched AS (
    SELECT DISTINCT sr.sr_customer_sk AS customer_sk
    FROM store_returns sr
    JOIN catalog_sales cs
      ON sr.sr_customer_sk = cs.cs_bill_customer_sk
     AND sr.sr_returned_date_sk < cs.cs_sold_date_sk
    JOIN catalog_returns cr
      ON cs.cs_order_number = cr.cr_order_number
     AND cs.cs_sold_date_sk < cr.cr_returned_date_sk
    JOIN web_sales ws
      ON cr.cr_returning_customer_sk = ws.ws_bill_customer_sk
     AND cr.cr_returned_date_sk < ws.ws_sold_date_sk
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
