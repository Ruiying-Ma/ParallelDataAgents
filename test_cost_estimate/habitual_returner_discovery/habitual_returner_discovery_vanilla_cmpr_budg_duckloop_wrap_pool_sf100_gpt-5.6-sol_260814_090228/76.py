import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=4)

template = r"""
SELECT '{cs_date}' AS cs_date, '{cs_customer}' AS cs_customer,
       '{cr_customer}' AS cr_customer, '{ws_date}' AS ws_date,
       '{ws_customer}' AS ws_customer,
       count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE
         / (SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner = 1) AS coverage,
       avg(l.habitual_returner)::DOUBLE AS purity,
       count(*) AS matched_customers
FROM (
    SELECT DISTINCT cs.cs_{cs_customer}_customer_sk AS customer_sk
    FROM catalog_sales cs
    JOIN catalog_returns cr
      ON cs.cs_order_number = cr.cr_order_number
     AND cs.cs_{cs_date}_date_sk < cr.cr_returned_date_sk
    JOIN web_sales ws
      ON cr.cr_{cr_customer}_customer_sk = ws.ws_{ws_customer}_customer_sk
     AND cr.cr_returned_date_sk < ws.ws_{ws_date}_date_sk
    WHERE cs.cs_{cs_customer}_customer_sk IS NOT NULL
) m
JOIN habitual_returner_labels l USING (customer_sk)
"""

con.loop(
    template,
    prefix="habitual_returner_labels",
    cs_date=["sold", "ship"],
    cs_customer=["bill", "ship"],
    cr_customer=["refunded", "returning"],
    ws_date=["sold", "ship"],
    ws_customer=["bill", "ship"],
    top_k=0.25,
    order_by=[("coverage", "desc"), ("purity", "desc")],
)
