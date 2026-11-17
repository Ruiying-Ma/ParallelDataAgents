import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=4)

prefix = r"""
WITH events AS MATERIALIZED (
    SELECT 'store_sale' AS kind, ss_sold_date_sk AS event_date, ss_customer_sk AS customer_sk,
           ss_customer_sk AS customer_key, ss_item_sk AS item_key, ss_ticket_number AS transaction_key,
           ss_cdemo_sk AS cdemo_key, ss_hdemo_sk AS hdemo_key, ss_addr_sk AS addr_key,
           ss_store_sk AS location_key, NULL::INTEGER AS warehouse_key,
           NULL::INTEGER AS reason_key, ss_promo_sk AS promo_key FROM store_sales
    UNION ALL
    SELECT 'store_return', sr_returned_date_sk, sr_customer_sk, sr_customer_sk, sr_item_sk,
           sr_ticket_number, sr_cdemo_sk, sr_hdemo_sk, sr_addr_sk, sr_store_sk,
           NULL::INTEGER, sr_reason_sk, NULL::INTEGER FROM store_returns
    UNION ALL
    SELECT 'catalog_sale_bill', cs_sold_date_sk, cs_bill_customer_sk, cs_bill_customer_sk,
           cs_item_sk, cs_order_number, cs_bill_cdemo_sk, cs_bill_hdemo_sk, cs_bill_addr_sk,
           cs_call_center_sk, cs_warehouse_sk, NULL::INTEGER, cs_promo_sk FROM catalog_sales
    UNION ALL
    SELECT 'catalog_sale_ship', cs_sold_date_sk, cs_ship_customer_sk, cs_ship_customer_sk,
           cs_item_sk, cs_order_number, cs_ship_cdemo_sk, cs_ship_hdemo_sk, cs_ship_addr_sk,
           cs_call_center_sk, cs_warehouse_sk, NULL::INTEGER, cs_promo_sk FROM catalog_sales
    UNION ALL
    SELECT 'catalog_return_refunded', cr_returned_date_sk, cr_refunded_customer_sk,
           cr_refunded_customer_sk, cr_item_sk, cr_order_number, cr_refunded_cdemo_sk,
           cr_refunded_hdemo_sk, cr_refunded_addr_sk, cr_call_center_sk, cr_warehouse_sk,
           cr_reason_sk, NULL::INTEGER FROM catalog_returns
    UNION ALL
    SELECT 'catalog_return_returning', cr_returned_date_sk, cr_returning_customer_sk,
           cr_returning_customer_sk, cr_item_sk, cr_order_number, cr_returning_cdemo_sk,
           cr_returning_hdemo_sk, cr_returning_addr_sk, cr_call_center_sk, cr_warehouse_sk,
           cr_reason_sk, NULL::INTEGER FROM catalog_returns
    UNION ALL
    SELECT 'web_sale_bill', ws_sold_date_sk, ws_bill_customer_sk, ws_bill_customer_sk,
           ws_item_sk, ws_order_number, ws_bill_cdemo_sk, ws_bill_hdemo_sk, ws_bill_addr_sk,
           ws_web_page_sk, ws_warehouse_sk, NULL::INTEGER, ws_promo_sk FROM web_sales
    UNION ALL
    SELECT 'web_sale_ship', ws_sold_date_sk, ws_ship_customer_sk, ws_ship_customer_sk,
           ws_item_sk, ws_order_number, ws_ship_cdemo_sk, ws_ship_hdemo_sk, ws_ship_addr_sk,
           ws_web_page_sk, ws_warehouse_sk, NULL::INTEGER, ws_promo_sk FROM web_sales
    UNION ALL
    SELECT 'web_return_refunded', wr_returned_date_sk, wr_refunded_customer_sk,
           wr_refunded_customer_sk, wr_item_sk, wr_order_number, wr_refunded_cdemo_sk,
           wr_refunded_hdemo_sk, wr_refunded_addr_sk, wr_web_page_sk, NULL::INTEGER,
           wr_reason_sk, NULL::INTEGER FROM web_returns
    UNION ALL
    SELECT 'web_return_returning', wr_returned_date_sk, wr_returning_customer_sk,
           wr_returning_customer_sk, wr_item_sk, wr_order_number, wr_returning_cdemo_sk,
           wr_returning_hdemo_sk, wr_returning_addr_sk, wr_web_page_sk, NULL::INTEGER,
           wr_reason_sk, NULL::INTEGER FROM web_returns
)
"""

template = r"""
SELECT metrics.*, least(coverage, purity) AS score
FROM (
    SELECT '{kind0}' AS kind0, '{key0}' AS key0,
           count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE
             / (SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner = 1) AS coverage,
           avg(l.habitual_returner)::DOUBLE AS purity,
           count(*) AS matched_customers
    FROM (
        SELECT DISTINCT e0.customer_sk
        FROM events e0
        JOIN events e1 ON e0.{key0}_key = e1.{key0}_key AND e0.event_date < e1.event_date
        JOIN events e2 ON e1.transaction_key = e2.transaction_key AND e1.event_date < e2.event_date
        JOIN events e3 ON e2.customer_key = e3.customer_key AND e2.event_date < e3.event_date
        WHERE e0.kind = '{kind0}'
          AND e1.kind = 'catalog_sale_bill'
          AND e2.kind = 'catalog_return_returning'
          AND e3.kind = 'web_sale_bill'
          AND e0.customer_sk IS NOT NULL
    ) m
    JOIN habitual_returner_labels l USING (customer_sk)
) metrics
"""

kinds = [
    "store_sale", "store_return", "catalog_sale_bill", "catalog_sale_ship",
    "catalog_return_refunded", "catalog_return_returning", "web_sale_bill",
    "web_sale_ship", "web_return_refunded", "web_return_returning",
]
keys = ["transaction", "customer", "item", "reason", "warehouse", "location", "addr", "cdemo", "hdemo", "promo"]

con.loop(
    template, prefix=prefix, kind0=kinds, key0=keys,
    top_k=0.1,
    order_by=[("score", "desc"), ("coverage", "desc"), ("purity", "desc")],
)
