import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='8GB', threads=4)
event_types = ['store_sale','store_return','catalog_sale','catalog_return','web_sale','web_return']
keys = ['customer_sk','item_sk','order_sk']

prefix = """
WITH events AS MATERIALIZED (
    SELECT 'store_sale' AS event_type, ss_customer_sk AS customer_sk, ss_sold_date_sk AS date_sk,
           ss_item_sk AS item_sk, ss_ticket_number AS order_sk
    FROM store_sales
    UNION ALL
    SELECT 'store_return', sr_customer_sk, sr_returned_date_sk, sr_item_sk, sr_ticket_number
    FROM store_returns
    UNION ALL
    SELECT 'catalog_sale', cs_bill_customer_sk, cs_sold_date_sk, cs_item_sk, cs_order_number
    FROM catalog_sales
    UNION ALL
    SELECT 'catalog_return', cr_refunded_customer_sk, cr_returned_date_sk, cr_item_sk, cr_order_number
    FROM catalog_returns
    UNION ALL
    SELECT 'web_sale', ws_bill_customer_sk, ws_sold_date_sk, ws_item_sk, ws_order_number
    FROM web_sales
    UNION ALL
    SELECT 'web_return', wr_refunded_customer_sk, wr_returned_date_sk, wr_item_sk, wr_order_number
    FROM web_returns
), label_counts AS MATERIALIZED (
    SELECT count(*) FILTER (WHERE habitual_returner = 1) AS positive_count
    FROM habitual_returner_labels
)
"""

template = """
SELECT '{first_type}' AS first_type, '{second_type}' AS second_type, '{third_type}' AS third_type,
       '{first_key}' AS first_key, '{second_key}' AS second_key,
       count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE / max(lc.positive_count) AS coverage,
       avg(l.habitual_returner)::DOUBLE AS purity,
       count(*) AS matched_count
FROM (
    SELECT DISTINCT e1.customer_sk
    FROM events e1
    JOIN events e2
      ON e1.{first_key} = e2.{first_key}
     AND e1.date_sk < e2.date_sk
    JOIN events e3
      ON e2.{second_key} = e3.{second_key}
     AND e2.date_sk < e3.date_sk
    WHERE e1.event_type = '{first_type}'
      AND e2.event_type = '{second_type}'
      AND e3.event_type = '{third_type}'
      AND e1.{first_key} IS NOT NULL
      AND e2.{second_key} IS NOT NULL
) m
JOIN habitual_returner_labels l USING (customer_sk)
CROSS JOIN label_counts lc
"""

con.loop(
    template,
    prefix=prefix,
    first_type=event_types,
    second_type=event_types,
    third_type=event_types,
    first_key=keys,
    second_key=keys,
    top_k=0.006,
    order_by=[('coverage','desc'),('purity','desc')],
)
