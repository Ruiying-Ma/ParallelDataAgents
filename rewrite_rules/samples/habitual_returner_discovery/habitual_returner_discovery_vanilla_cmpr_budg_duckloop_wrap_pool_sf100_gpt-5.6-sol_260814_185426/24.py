import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=4)

prefix = """
WITH events AS MATERIALIZED (
    SELECT 'store_sale' AS event_type, ss_customer_sk AS customer_sk,
           ss_sold_date_sk AS event_date, ss_customer_sk AS customer_key,
           ss_item_sk AS item_key, ss_ticket_number AS transaction_key
    FROM store_sales WHERE ss_customer_sk IS NOT NULL AND ss_sold_date_sk IS NOT NULL
    UNION ALL
    SELECT 'store_return', sr_customer_sk, sr_returned_date_sk, sr_customer_sk,
           sr_item_sk, sr_ticket_number
    FROM store_returns WHERE sr_customer_sk IS NOT NULL AND sr_returned_date_sk IS NOT NULL
    UNION ALL
    SELECT 'catalog_sale_bill', cs_bill_customer_sk, cs_sold_date_sk, cs_bill_customer_sk,
           cs_item_sk, cs_order_number
    FROM catalog_sales WHERE cs_bill_customer_sk IS NOT NULL AND cs_sold_date_sk IS NOT NULL
    UNION ALL
    SELECT 'catalog_sale_ship', cs_ship_customer_sk, cs_sold_date_sk, cs_ship_customer_sk,
           cs_item_sk, cs_order_number
    FROM catalog_sales WHERE cs_ship_customer_sk IS NOT NULL AND cs_sold_date_sk IS NOT NULL
    UNION ALL
    SELECT 'catalog_return_refunded', cr_refunded_customer_sk, cr_returned_date_sk, cr_refunded_customer_sk,
           cr_item_sk, cr_order_number
    FROM catalog_returns WHERE cr_refunded_customer_sk IS NOT NULL AND cr_returned_date_sk IS NOT NULL
    UNION ALL
    SELECT 'catalog_return_returning', cr_returning_customer_sk, cr_returned_date_sk, cr_returning_customer_sk,
           cr_item_sk, cr_order_number
    FROM catalog_returns WHERE cr_returning_customer_sk IS NOT NULL AND cr_returned_date_sk IS NOT NULL
    UNION ALL
    SELECT 'web_sale_bill', ws_bill_customer_sk, ws_sold_date_sk, ws_bill_customer_sk,
           ws_item_sk, ws_order_number
    FROM web_sales WHERE ws_bill_customer_sk IS NOT NULL AND ws_sold_date_sk IS NOT NULL
    UNION ALL
    SELECT 'web_sale_ship', ws_ship_customer_sk, ws_sold_date_sk, ws_ship_customer_sk,
           ws_item_sk, ws_order_number
    FROM web_sales WHERE ws_ship_customer_sk IS NOT NULL AND ws_sold_date_sk IS NOT NULL
    UNION ALL
    SELECT 'web_return_refunded', wr_refunded_customer_sk, wr_returned_date_sk, wr_refunded_customer_sk,
           wr_item_sk, wr_order_number
    FROM web_returns WHERE wr_refunded_customer_sk IS NOT NULL AND wr_returned_date_sk IS NOT NULL
    UNION ALL
    SELECT 'web_return_returning', wr_returning_customer_sk, wr_returned_date_sk, wr_returning_customer_sk,
           wr_item_sk, wr_order_number
    FROM web_returns WHERE wr_returning_customer_sk IS NOT NULL AND wr_returned_date_sk IS NOT NULL
), label_stats AS MATERIALIZED (
    SELECT count(*) FILTER (WHERE habitual_returner = 1) AS positives
    FROM habitual_returner_labels
)
"""

template = """
, matched AS (
    SELECT DISTINCT e1.customer_sk
    FROM events e1
    JOIN events e2
      ON e1.{key} = e2.{key}
     AND e1.event_date < e2.event_date
    WHERE e1.event_type = '{event1}'
      AND e2.event_type = '{event2}'
), scored AS (
    SELECT count(*) AS matched_count,
           count(*) FILTER (WHERE l.habitual_returner = 1) AS positive_matched,
           count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE / any_value(s.positives) AS coverage,
           avg(l.habitual_returner)::DOUBLE AS purity
    FROM matched m
    JOIN habitual_returner_labels l USING (customer_sk)
    CROSS JOIN label_stats s
)
SELECT matched_count, positive_matched, coverage, purity,
       least(coverage, purity) AS score
FROM scored
"""

sales = [
    "store_sale",
    "catalog_sale_bill",
    "catalog_sale_ship",
    "web_sale_bill",
    "web_sale_ship",
]
returns = [
    "store_return",
    "catalog_return_refunded",
    "catalog_return_returning",
    "web_return_refunded",
    "web_return_returning",
]
event1 = sales + returns
event2 = sales + returns

con.loop(
    template,
    prefix=prefix,
    event1=event1,
    event2=event2,
    key=["customer_key", "item_key", "transaction_key"],
    where=lambda event1, event2, key: (event1 in sales) != (event2 in sales),
    top_k=0.08,
    order_by=[("score", "desc"), ("coverage", "desc"), ("purity", "desc")],
)
