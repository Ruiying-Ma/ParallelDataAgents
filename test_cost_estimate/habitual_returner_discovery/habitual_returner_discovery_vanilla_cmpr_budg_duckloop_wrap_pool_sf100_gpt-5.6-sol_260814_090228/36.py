import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=4)

prefix = r"""
WITH events AS MATERIALIZED (
    SELECT 'store_sale' AS kind, ss_sold_date_sk AS event_date,
           ss_customer_sk AS customer_sk, ss_customer_sk AS customer_key,
           ss_item_sk AS item_key, ss_ticket_number AS transaction_key
    FROM store_sales
    UNION ALL
    SELECT 'store_return', sr_returned_date_sk, sr_customer_sk, sr_customer_sk,
           sr_item_sk, sr_ticket_number
    FROM store_returns
    UNION ALL
    SELECT 'catalog_sale', cs_sold_date_sk, cs_bill_customer_sk, cs_bill_customer_sk,
           cs_item_sk, cs_order_number
    FROM catalog_sales
    UNION ALL
    SELECT 'catalog_return', cr_returned_date_sk, cr_refunded_customer_sk,
           cr_refunded_customer_sk, cr_item_sk, cr_order_number
    FROM catalog_returns
    UNION ALL
    SELECT 'web_sale', ws_sold_date_sk, ws_bill_customer_sk, ws_bill_customer_sk,
           ws_item_sk, ws_order_number
    FROM web_sales
    UNION ALL
    SELECT 'web_return', wr_returned_date_sk, wr_refunded_customer_sk,
           wr_refunded_customer_sk, wr_item_sk, wr_order_number
    FROM web_returns
)
"""

template = r"""
SELECT metrics.*, least(coverage, purity) AS score
FROM (
    SELECT
        '{kind1}' AS kind1, '{kind2}' AS kind2, '{kind3}' AS kind3,
        '{key1}' AS key1, '{key2}' AS key2,
        count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE
            / (SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner = 1) AS coverage,
        avg(l.habitual_returner)::DOUBLE AS purity,
        count(*) AS matched_customers
    FROM (
        SELECT DISTINCT e1.customer_sk
        FROM events e1
        JOIN events e2
          ON e1.{key1}_key = e2.{key1}_key
         AND e1.event_date < e2.event_date
        JOIN events e3
          ON e2.{key2}_key = e3.{key2}_key
         AND e2.event_date < e3.event_date
        WHERE e1.kind = '{kind1}'
          AND e2.kind = '{kind2}'
          AND e3.kind = '{kind3}'
          AND e1.customer_sk IS NOT NULL
    ) m
    JOIN habitual_returner_labels l USING (customer_sk)
) metrics
"""

kinds = [
    "store_sale", "store_return", "catalog_sale",
    "catalog_return", "web_sale", "web_return",
]
keys = ["customer", "item", "transaction"]

con.loop(
    template,
    prefix=prefix,
    kind1=kinds,
    kind2=kinds,
    kind3=kinds,
    key1=keys,
    key2=keys,
    top_k=0.02,
    order_by=[("score", "desc"), ("coverage", "desc"), ("purity", "desc")],
)
