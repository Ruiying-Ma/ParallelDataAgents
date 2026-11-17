WITH events AS (SELECT 'store_sales' AS activity, 'sold' AS date_kind, ss_sold_date_sk AS date_sk, ss_customer_sk AS customer_primary, NULL::INTEGER AS customer_alt, ss_item_sk AS item_sk, ss_ticket_number AS transaction_sk, ss_cdemo_sk AS cdemo_primary, NULL::INTEGER AS cdemo_alt, ss_hdemo_sk AS hdemo_primary, NULL::INTEGER AS hdemo_alt, ss_addr_sk AS address_primary, NULL::INTEGER AS address_alt, ss_store_sk AS location_sk, NULL::INTEGER AS page_sk, NULL::INTEGER AS ship_mode_sk, NULL::INTEGER AS warehouse_sk, ss_promo_sk AS promo_sk, NULL::INTEGER AS reason_sk, ss_sold_time_sk AS time_sk, NULL::INTEGER AS site_sk FROM store_sales WHERE ss_sold_date_sk IS NOT NULL
UNION ALL
SELECT 'store_returns' AS activity, 'returned' AS date_kind, sr_returned_date_sk AS date_sk, sr_customer_sk AS customer_primary, NULL::INTEGER AS customer_alt, sr_item_sk AS item_sk, sr_ticket_number AS transaction_sk, sr_cdemo_sk AS cdemo_primary, NULL::INTEGER AS cdemo_alt, sr_hdemo_sk AS hdemo_primary, NULL::INTEGER AS hdemo_alt, sr_addr_sk AS address_primary, NULL::INTEGER AS address_alt, sr_store_sk AS location_sk, NULL::INTEGER AS page_sk, NULL::INTEGER AS ship_mode_sk, NULL::INTEGER AS warehouse_sk, NULL::INTEGER AS promo_sk, sr_reason_sk AS reason_sk, sr_return_time_sk AS time_sk, NULL::INTEGER AS site_sk FROM store_returns WHERE sr_returned_date_sk IS NOT NULL
UNION ALL
SELECT 'catalog_sales' AS activity, 'sold' AS date_kind, cs_sold_date_sk AS date_sk, cs_bill_customer_sk AS customer_primary, cs_ship_customer_sk AS customer_alt, cs_item_sk AS item_sk, cs_order_number AS transaction_sk, cs_bill_cdemo_sk AS cdemo_primary, cs_ship_cdemo_sk AS cdemo_alt, cs_bill_hdemo_sk AS hdemo_primary, cs_ship_hdemo_sk AS hdemo_alt, cs_bill_addr_sk AS address_primary, cs_ship_addr_sk AS address_alt, cs_call_center_sk AS location_sk, cs_catalog_page_sk AS page_sk, cs_ship_mode_sk AS ship_mode_sk, cs_warehouse_sk AS warehouse_sk, cs_promo_sk AS promo_sk, NULL::INTEGER AS reason_sk, cs_sold_time_sk AS time_sk, NULL::INTEGER AS site_sk FROM catalog_sales WHERE cs_sold_date_sk IS NOT NULL
UNION ALL
SELECT 'catalog_sales' AS activity, 'shipped' AS date_kind, cs_ship_date_sk AS date_sk, cs_bill_customer_sk AS customer_primary, cs_ship_customer_sk AS customer_alt, cs_item_sk AS item_sk, cs_order_number AS transaction_sk, cs_bill_cdemo_sk AS cdemo_primary, cs_ship_cdemo_sk AS cdemo_alt, cs_bill_hdemo_sk AS hdemo_primary, cs_ship_hdemo_sk AS hdemo_alt, cs_bill_addr_sk AS address_primary, cs_ship_addr_sk AS address_alt, cs_call_center_sk AS location_sk, cs_catalog_page_sk AS page_sk, cs_ship_mode_sk AS ship_mode_sk, cs_warehouse_sk AS warehouse_sk, cs_promo_sk AS promo_sk, NULL::INTEGER AS reason_sk, cs_sold_time_sk AS time_sk, NULL::INTEGER AS site_sk FROM catalog_sales WHERE cs_ship_date_sk IS NOT NULL
UNION ALL
SELECT 'catalog_returns' AS activity, 'returned' AS date_kind, cr_returned_date_sk AS date_sk, cr_returning_customer_sk AS customer_primary, cr_refunded_customer_sk AS customer_alt, cr_item_sk AS item_sk, cr_order_number AS transaction_sk, cr_returning_cdemo_sk AS cdemo_primary, cr_refunded_cdemo_sk AS cdemo_alt, cr_returning_hdemo_sk AS hdemo_primary, cr_refunded_hdemo_sk AS hdemo_alt, cr_returning_addr_sk AS address_primary, cr_refunded_addr_sk AS address_alt, cr_call_center_sk AS location_sk, cr_catalog_page_sk AS page_sk, cr_ship_mode_sk AS ship_mode_sk, cr_warehouse_sk AS warehouse_sk, NULL::INTEGER AS promo_sk, cr_reason_sk AS reason_sk, cr_returned_time_sk AS time_sk, NULL::INTEGER AS site_sk FROM catalog_returns WHERE cr_returned_date_sk IS NOT NULL
UNION ALL
SELECT 'web_sales' AS activity, 'sold' AS date_kind, ws_sold_date_sk AS date_sk, ws_bill_customer_sk AS customer_primary, ws_ship_customer_sk AS customer_alt, ws_item_sk AS item_sk, ws_order_number AS transaction_sk, ws_bill_cdemo_sk AS cdemo_primary, ws_ship_cdemo_sk AS cdemo_alt, ws_bill_hdemo_sk AS hdemo_primary, ws_ship_hdemo_sk AS hdemo_alt, ws_bill_addr_sk AS address_primary, ws_ship_addr_sk AS address_alt, NULL::INTEGER AS location_sk, ws_web_page_sk AS page_sk, ws_ship_mode_sk AS ship_mode_sk, ws_warehouse_sk AS warehouse_sk, ws_promo_sk AS promo_sk, NULL::INTEGER AS reason_sk, ws_sold_time_sk AS time_sk, ws_web_site_sk AS site_sk FROM web_sales WHERE ws_sold_date_sk IS NOT NULL
UNION ALL
SELECT 'web_sales' AS activity, 'shipped' AS date_kind, ws_ship_date_sk AS date_sk, ws_bill_customer_sk AS customer_primary, ws_ship_customer_sk AS customer_alt, ws_item_sk AS item_sk, ws_order_number AS transaction_sk, ws_bill_cdemo_sk AS cdemo_primary, ws_ship_cdemo_sk AS cdemo_alt, ws_bill_hdemo_sk AS hdemo_primary, ws_ship_hdemo_sk AS hdemo_alt, ws_bill_addr_sk AS address_primary, ws_ship_addr_sk AS address_alt, NULL::INTEGER AS location_sk, ws_web_page_sk AS page_sk, ws_ship_mode_sk AS ship_mode_sk, ws_warehouse_sk AS warehouse_sk, ws_promo_sk AS promo_sk, NULL::INTEGER AS reason_sk, ws_sold_time_sk AS time_sk, ws_web_site_sk AS site_sk FROM web_sales WHERE ws_ship_date_sk IS NOT NULL
UNION ALL
SELECT 'web_returns' AS activity, 'returned' AS date_kind, wr_returned_date_sk AS date_sk, wr_returning_customer_sk AS customer_primary, wr_refunded_customer_sk AS customer_alt, wr_item_sk AS item_sk, wr_order_number AS transaction_sk, wr_returning_cdemo_sk AS cdemo_primary, wr_refunded_cdemo_sk AS cdemo_alt, wr_returning_hdemo_sk AS hdemo_primary, wr_refunded_hdemo_sk AS hdemo_alt, wr_returning_addr_sk AS address_primary, wr_refunded_addr_sk AS address_alt, NULL::INTEGER AS location_sk, wr_web_page_sk AS page_sk, NULL::INTEGER AS ship_mode_sk, NULL::INTEGER AS warehouse_sk, NULL::INTEGER AS promo_sk, wr_reason_sk AS reason_sk, wr_returned_time_sk AS time_sk, NULL::INTEGER AS site_sk FROM web_returns WHERE wr_returned_date_sk IS NOT NULL),
label_stats AS (
  SELECT count(*) FILTER (WHERE habitual_returner=1) AS positives
  FROM habitual_returner_labels
),
events_labeled AS (
  SELECT events.*, label_stats.positives
  FROM events CROSS JOIN label_stats
),
prefix_rows AS (
SELECT DISTINCT 'prefix' AS row_type, 'store_sales.ss_sold_date_sk->store_returns.sr_returned_date_sk by customer:ss_customer_sk=sr_customer_sk; customer=ss_customer_sk' AS prefix_id,
       e1.customer_primary AS selected_customer_sk,
       e2.activity, e2.date_kind, e2.date_sk,
       e2.customer_primary, e2.customer_alt, e2.item_sk, e2.transaction_sk, e2.cdemo_primary, e2.cdemo_alt, e2.hdemo_primary, e2.hdemo_alt, e2.address_primary, e2.address_alt, e2.location_sk, e2.page_sk, e2.ship_mode_sk, e2.warehouse_sk, e2.promo_sk, e2.reason_sk, e2.time_sk, e2.site_sk, e1.positives
FROM events_labeled e1
JOIN events_labeled e2
  ON e1.customer_primary = e2.customer_primary
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = 'store_sales' AND e1.date_kind = 'sold'
  AND e2.activity = 'store_returns' AND e2.date_kind = 'returned'
  AND e1.customer_primary IS NOT NULL AND e1.customer_primary IS NOT NULL

UNION ALL

SELECT DISTINCT 'prefix' AS row_type, 'store_sales.ss_sold_date_sk->store_returns.sr_returned_date_sk by item:ss_item_sk=sr_item_sk; customer=ss_customer_sk' AS prefix_id,
       e1.customer_primary AS selected_customer_sk,
       e2.activity, e2.date_kind, e2.date_sk,
       e2.customer_primary, e2.customer_alt, e2.item_sk, e2.transaction_sk, e2.cdemo_primary, e2.cdemo_alt, e2.hdemo_primary, e2.hdemo_alt, e2.address_primary, e2.address_alt, e2.location_sk, e2.page_sk, e2.ship_mode_sk, e2.warehouse_sk, e2.promo_sk, e2.reason_sk, e2.time_sk, e2.site_sk, e1.positives
FROM events_labeled e1
JOIN events_labeled e2
  ON e1.item_sk = e2.item_sk
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = 'store_sales' AND e1.date_kind = 'sold'
  AND e2.activity = 'store_returns' AND e2.date_kind = 'returned'
  AND e1.customer_primary IS NOT NULL AND e1.item_sk IS NOT NULL

UNION ALL

SELECT DISTINCT 'prefix' AS row_type, 'store_sales.ss_sold_date_sk->catalog_returns.cr_returned_date_sk by customer:ss_customer_sk=cr_refunded_customer_sk; customer=ss_customer_sk' AS prefix_id,
       e1.customer_primary AS selected_customer_sk,
       e2.activity, e2.date_kind, e2.date_sk,
       e2.customer_primary, e2.customer_alt, e2.item_sk, e2.transaction_sk, e2.cdemo_primary, e2.cdemo_alt, e2.hdemo_primary, e2.hdemo_alt, e2.address_primary, e2.address_alt, e2.location_sk, e2.page_sk, e2.ship_mode_sk, e2.warehouse_sk, e2.promo_sk, e2.reason_sk, e2.time_sk, e2.site_sk, e1.positives
FROM events_labeled e1
JOIN events_labeled e2
  ON e1.customer_primary = e2.customer_alt
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = 'store_sales' AND e1.date_kind = 'sold'
  AND e2.activity = 'catalog_returns' AND e2.date_kind = 'returned'
  AND e1.customer_primary IS NOT NULL AND e1.customer_primary IS NOT NULL

UNION ALL

SELECT DISTINCT 'prefix' AS row_type, 'store_returns.sr_returned_date_sk->store_sales.ss_sold_date_sk by customer:sr_customer_sk=ss_customer_sk; customer=sr_customer_sk' AS prefix_id,
       e1.customer_primary AS selected_customer_sk,
       e2.activity, e2.date_kind, e2.date_sk,
       e2.customer_primary, e2.customer_alt, e2.item_sk, e2.transaction_sk, e2.cdemo_primary, e2.cdemo_alt, e2.hdemo_primary, e2.hdemo_alt, e2.address_primary, e2.address_alt, e2.location_sk, e2.page_sk, e2.ship_mode_sk, e2.warehouse_sk, e2.promo_sk, e2.reason_sk, e2.time_sk, e2.site_sk, e1.positives
FROM events_labeled e1
JOIN events_labeled e2
  ON e1.customer_primary = e2.customer_primary
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = 'store_returns' AND e1.date_kind = 'returned'
  AND e2.activity = 'store_sales' AND e2.date_kind = 'sold'
  AND e1.customer_primary IS NOT NULL AND e1.customer_primary IS NOT NULL

UNION ALL

SELECT DISTINCT 'prefix' AS row_type, 'store_returns.sr_returned_date_sk->catalog_sales.cs_sold_date_sk by customer:sr_customer_sk=cs_bill_customer_sk; customer=sr_customer_sk' AS prefix_id,
       e1.customer_primary AS selected_customer_sk,
       e2.activity, e2.date_kind, e2.date_sk,
       e2.customer_primary, e2.customer_alt, e2.item_sk, e2.transaction_sk, e2.cdemo_primary, e2.cdemo_alt, e2.hdemo_primary, e2.hdemo_alt, e2.address_primary, e2.address_alt, e2.location_sk, e2.page_sk, e2.ship_mode_sk, e2.warehouse_sk, e2.promo_sk, e2.reason_sk, e2.time_sk, e2.site_sk, e1.positives
FROM events_labeled e1
JOIN events_labeled e2
  ON e1.customer_primary = e2.customer_primary
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = 'store_returns' AND e1.date_kind = 'returned'
  AND e2.activity = 'catalog_sales' AND e2.date_kind = 'sold'
  AND e1.customer_primary IS NOT NULL AND e1.customer_primary IS NOT NULL

UNION ALL

SELECT DISTINCT 'prefix' AS row_type, 'store_returns.sr_returned_date_sk->catalog_sales.cs_ship_date_sk by customer:sr_customer_sk=cs_bill_customer_sk; customer=sr_customer_sk' AS prefix_id,
       e1.customer_primary AS selected_customer_sk,
       e2.activity, e2.date_kind, e2.date_sk,
       e2.customer_primary, e2.customer_alt, e2.item_sk, e2.transaction_sk, e2.cdemo_primary, e2.cdemo_alt, e2.hdemo_primary, e2.hdemo_alt, e2.address_primary, e2.address_alt, e2.location_sk, e2.page_sk, e2.ship_mode_sk, e2.warehouse_sk, e2.promo_sk, e2.reason_sk, e2.time_sk, e2.site_sk, e1.positives
FROM events_labeled e1
JOIN events_labeled e2
  ON e1.customer_primary = e2.customer_primary
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = 'store_returns' AND e1.date_kind = 'returned'
  AND e2.activity = 'catalog_sales' AND e2.date_kind = 'shipped'
  AND e1.customer_primary IS NOT NULL AND e1.customer_primary IS NOT NULL

UNION ALL

SELECT DISTINCT 'prefix' AS row_type, 'catalog_sales.cs_sold_date_sk->catalog_returns.cr_returned_date_sk by customer:cs_bill_customer_sk=cr_refunded_customer_sk; customer=cs_bill_customer_sk' AS prefix_id,
       e1.customer_primary AS selected_customer_sk,
       e2.activity, e2.date_kind, e2.date_sk,
       e2.customer_primary, e2.customer_alt, e2.item_sk, e2.transaction_sk, e2.cdemo_primary, e2.cdemo_alt, e2.hdemo_primary, e2.hdemo_alt, e2.address_primary, e2.address_alt, e2.location_sk, e2.page_sk, e2.ship_mode_sk, e2.warehouse_sk, e2.promo_sk, e2.reason_sk, e2.time_sk, e2.site_sk, e1.positives
FROM events_labeled e1
JOIN events_labeled e2
  ON e1.customer_primary = e2.customer_alt
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = 'catalog_sales' AND e1.date_kind = 'sold'
  AND e2.activity = 'catalog_returns' AND e2.date_kind = 'returned'
  AND e1.customer_primary IS NOT NULL AND e1.customer_primary IS NOT NULL

UNION ALL

SELECT DISTINCT 'prefix' AS row_type, 'catalog_sales.cs_sold_date_sk->catalog_returns.cr_returned_date_sk by item:cs_item_sk=cr_item_sk; customer=cs_bill_customer_sk' AS prefix_id,
       e1.customer_primary AS selected_customer_sk,
       e2.activity, e2.date_kind, e2.date_sk,
       e2.customer_primary, e2.customer_alt, e2.item_sk, e2.transaction_sk, e2.cdemo_primary, e2.cdemo_alt, e2.hdemo_primary, e2.hdemo_alt, e2.address_primary, e2.address_alt, e2.location_sk, e2.page_sk, e2.ship_mode_sk, e2.warehouse_sk, e2.promo_sk, e2.reason_sk, e2.time_sk, e2.site_sk, e1.positives
FROM events_labeled e1
JOIN events_labeled e2
  ON e1.item_sk = e2.item_sk
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = 'catalog_sales' AND e1.date_kind = 'sold'
  AND e2.activity = 'catalog_returns' AND e2.date_kind = 'returned'
  AND e1.customer_primary IS NOT NULL AND e1.item_sk IS NOT NULL

UNION ALL

SELECT DISTINCT 'prefix' AS row_type, 'catalog_sales.cs_sold_date_sk->catalog_returns.cr_returned_date_sk by transaction:cs_order_number=cr_order_number; customer=cs_bill_customer_sk' AS prefix_id,
       e1.customer_primary AS selected_customer_sk,
       e2.activity, e2.date_kind, e2.date_sk,
       e2.customer_primary, e2.customer_alt, e2.item_sk, e2.transaction_sk, e2.cdemo_primary, e2.cdemo_alt, e2.hdemo_primary, e2.hdemo_alt, e2.address_primary, e2.address_alt, e2.location_sk, e2.page_sk, e2.ship_mode_sk, e2.warehouse_sk, e2.promo_sk, e2.reason_sk, e2.time_sk, e2.site_sk, e1.positives
FROM events_labeled e1
JOIN events_labeled e2
  ON e1.transaction_sk = e2.transaction_sk
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = 'catalog_sales' AND e1.date_kind = 'sold'
  AND e2.activity = 'catalog_returns' AND e2.date_kind = 'returned'
  AND e1.customer_primary IS NOT NULL AND e1.transaction_sk IS NOT NULL

UNION ALL

SELECT DISTINCT 'prefix' AS row_type, 'catalog_sales.cs_ship_date_sk->catalog_returns.cr_returned_date_sk by customer:cs_bill_customer_sk=cr_refunded_customer_sk; customer=cs_bill_customer_sk' AS prefix_id,
       e1.customer_primary AS selected_customer_sk,
       e2.activity, e2.date_kind, e2.date_sk,
       e2.customer_primary, e2.customer_alt, e2.item_sk, e2.transaction_sk, e2.cdemo_primary, e2.cdemo_alt, e2.hdemo_primary, e2.hdemo_alt, e2.address_primary, e2.address_alt, e2.location_sk, e2.page_sk, e2.ship_mode_sk, e2.warehouse_sk, e2.promo_sk, e2.reason_sk, e2.time_sk, e2.site_sk, e1.positives
FROM events_labeled e1
JOIN events_labeled e2
  ON e1.customer_primary = e2.customer_alt
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = 'catalog_sales' AND e1.date_kind = 'shipped'
  AND e2.activity = 'catalog_returns' AND e2.date_kind = 'returned'
  AND e1.customer_primary IS NOT NULL AND e1.customer_primary IS NOT NULL

UNION ALL

SELECT DISTINCT 'prefix' AS row_type, 'catalog_sales.cs_ship_date_sk->catalog_returns.cr_returned_date_sk by item:cs_item_sk=cr_item_sk; customer=cs_bill_customer_sk' AS prefix_id,
       e1.customer_primary AS selected_customer_sk,
       e2.activity, e2.date_kind, e2.date_sk,
       e2.customer_primary, e2.customer_alt, e2.item_sk, e2.transaction_sk, e2.cdemo_primary, e2.cdemo_alt, e2.hdemo_primary, e2.hdemo_alt, e2.address_primary, e2.address_alt, e2.location_sk, e2.page_sk, e2.ship_mode_sk, e2.warehouse_sk, e2.promo_sk, e2.reason_sk, e2.time_sk, e2.site_sk, e1.positives
FROM events_labeled e1
JOIN events_labeled e2
  ON e1.item_sk = e2.item_sk
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = 'catalog_sales' AND e1.date_kind = 'shipped'
  AND e2.activity = 'catalog_returns' AND e2.date_kind = 'returned'
  AND e1.customer_primary IS NOT NULL AND e1.item_sk IS NOT NULL

UNION ALL

SELECT DISTINCT 'prefix' AS row_type, 'catalog_sales.cs_ship_date_sk->catalog_returns.cr_returned_date_sk by transaction:cs_order_number=cr_order_number; customer=cs_bill_customer_sk' AS prefix_id,
       e1.customer_primary AS selected_customer_sk,
       e2.activity, e2.date_kind, e2.date_sk,
       e2.customer_primary, e2.customer_alt, e2.item_sk, e2.transaction_sk, e2.cdemo_primary, e2.cdemo_alt, e2.hdemo_primary, e2.hdemo_alt, e2.address_primary, e2.address_alt, e2.location_sk, e2.page_sk, e2.ship_mode_sk, e2.warehouse_sk, e2.promo_sk, e2.reason_sk, e2.time_sk, e2.site_sk, e1.positives
FROM events_labeled e1
JOIN events_labeled e2
  ON e1.transaction_sk = e2.transaction_sk
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = 'catalog_sales' AND e1.date_kind = 'shipped'
  AND e2.activity = 'catalog_returns' AND e2.date_kind = 'returned'
  AND e1.customer_primary IS NOT NULL AND e1.transaction_sk IS NOT NULL
),
name AS (
  SELECT 'event' AS row_type, NULL::VARCHAR AS prefix_id,
         NULL::INTEGER AS selected_customer_sk,
         activity, date_kind, date_sk, customer_primary, customer_alt, item_sk, transaction_sk, cdemo_primary, cdemo_alt, hdemo_primary, hdemo_alt, address_primary, address_alt, location_sk, page_sk, ship_mode_sk, warehouse_sk, promo_sk, reason_sk, time_sk, site_sk, positives
  FROM events_labeled
  UNION ALL
  SELECT row_type, prefix_id, selected_customer_sk,
         activity, date_kind, date_sk, customer_primary, customer_alt, item_sk, transaction_sk, cdemo_primary, cdemo_alt, hdemo_primary, hdemo_alt, address_primary, address_alt, location_sk, page_sk, ship_mode_sk, warehouse_sk, promo_sk, reason_sk, time_sk, site_sk, positives
  FROM prefix_rows
)