import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='8GB', threads=4)
event_types = ['store_sale','store_return','catalog_sale','catalog_return','web_sale','web_return']
keys = ['customer_sk','item_sk','order_sk','cdemo_sk','hdemo_sk','addr_sk','channel_sk','reason_promo_sk','time_sk']

prefix = """
WITH events AS MATERIALIZED (
    SELECT 'store_sale' AS event_type, ss_customer_sk AS customer_sk, ss_sold_date_sk AS date_sk,
           ss_item_sk AS item_sk, ss_ticket_number AS order_sk, ss_cdemo_sk AS cdemo_sk,
           ss_hdemo_sk AS hdemo_sk, ss_addr_sk AS addr_sk, ss_store_sk AS channel_sk,
           ss_promo_sk AS reason_promo_sk, ss_sold_time_sk AS time_sk FROM store_sales
    UNION ALL SELECT 'store_return', sr_customer_sk, sr_returned_date_sk, sr_item_sk, sr_ticket_number,
           sr_cdemo_sk, sr_hdemo_sk, sr_addr_sk, sr_store_sk, sr_reason_sk, sr_return_time_sk FROM store_returns
    UNION ALL SELECT 'catalog_sale', cs_bill_customer_sk, cs_sold_date_sk, cs_item_sk, cs_order_number,
           cs_bill_cdemo_sk, cs_bill_hdemo_sk, cs_bill_addr_sk, cs_catalog_page_sk, cs_promo_sk, cs_sold_time_sk FROM catalog_sales
    UNION ALL SELECT 'catalog_return', cr_refunded_customer_sk, cr_returned_date_sk, cr_item_sk, cr_order_number,
           cr_refunded_cdemo_sk, cr_refunded_hdemo_sk, cr_refunded_addr_sk, cr_catalog_page_sk, cr_reason_sk, cr_returned_time_sk FROM catalog_returns
    UNION ALL SELECT 'web_sale', ws_bill_customer_sk, ws_sold_date_sk, ws_item_sk, ws_order_number,
           ws_bill_cdemo_sk, ws_bill_hdemo_sk, ws_bill_addr_sk, ws_web_page_sk, ws_promo_sk, ws_sold_time_sk FROM web_sales
    UNION ALL SELECT 'web_return', wr_refunded_customer_sk, wr_returned_date_sk, wr_item_sk, wr_order_number,
           wr_refunded_cdemo_sk, wr_refunded_hdemo_sk, wr_refunded_addr_sk, wr_web_page_sk, wr_reason_sk, wr_returned_time_sk FROM web_returns
), label_counts AS MATERIALIZED (
    SELECT count(*) FILTER (WHERE habitual_returner = 1) AS positive_count FROM habitual_returner_labels
)
"""

candidates = []
for event_type in event_types:
    for key in keys:
        candidates.append((
            f"right:{event_type}:{key}",
            f"""SELECT DISTINCT e1.customer_sk
                FROM events e1
                JOIN events e2 ON e1.customer_sk = e2.customer_sk AND e1.date_sk < e2.date_sk
                JOIN events e3 ON e2.order_sk = e3.order_sk AND e2.date_sk < e3.date_sk
                JOIN events e4 ON e3.{key} = e4.{key} AND e3.date_sk < e4.date_sk
                WHERE e1.event_type='store_return' AND e2.event_type='catalog_sale'
                  AND e3.event_type='catalog_return' AND e4.event_type='{event_type}'
                  AND e3.{key} IS NOT NULL"""
        ))
        candidates.append((
            f"left:{event_type}:{key}",
            f"""SELECT DISTINCT e0.customer_sk
                FROM events e0
                JOIN events e1 ON e0.{key} = e1.{key} AND e0.date_sk < e1.date_sk
                JOIN events e2 ON e1.customer_sk = e2.customer_sk AND e1.date_sk < e2.date_sk
                JOIN events e3 ON e2.order_sk = e3.order_sk AND e2.date_sk < e3.date_sk
                WHERE e0.event_type='{event_type}' AND e1.event_type='store_return'
                  AND e2.event_type='catalog_sale' AND e3.event_type='catalog_return'
                  AND e0.{key} IS NOT NULL"""
        ))

names = [name for name, _ in candidates]
queries = [query for _, query in candidates]

template = """
SELECT '{candidate_name}' AS candidate,
       count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE / max(lc.positive_count) AS coverage,
       avg(l.habitual_returner)::DOUBLE AS purity,
       count(*) AS matched_count
FROM ({chain_query}) m
JOIN habitual_returner_labels l USING (customer_sk)
CROSS JOIN label_counts lc
"""

con.loop(
    template,
    prefix=prefix,
    candidate_name=names,
    chain_query=queries,
    where=lambda candidate_name, chain_query: names.index(candidate_name) == queries.index(chain_query),
    top_k=0.08,
    order_by=[('coverage','desc'),('purity','desc')],
)
