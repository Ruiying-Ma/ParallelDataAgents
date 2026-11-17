import duckdb
from activity_config import activities

keys = {
    "ss": [
        "ss_sold_time_sk",
        "ss_item_sk",
        "ss_customer_sk",
        "ss_cdemo_sk",
        "ss_hdemo_sk",
        "ss_addr_sk",
        "ss_store_sk",
        "ss_promo_sk",
        "ss_ticket_number",
    ],
    "sr": [
        "sr_return_time_sk",
        "sr_item_sk",
        "sr_customer_sk",
        "sr_cdemo_sk",
        "sr_hdemo_sk",
        "sr_addr_sk",
        "sr_store_sk",
        "sr_reason_sk",
        "sr_ticket_number",
    ],
    "cs": [
        "cs_sold_time_sk",
        "cs_ship_date_sk",
        "cs_bill_customer_sk",
        "cs_bill_cdemo_sk",
        "cs_bill_hdemo_sk",
        "cs_bill_addr_sk",
        "cs_ship_customer_sk",
        "cs_ship_cdemo_sk",
        "cs_ship_hdemo_sk",
        "cs_ship_addr_sk",
        "cs_call_center_sk",
        "cs_catalog_page_sk",
        "cs_ship_mode_sk",
        "cs_warehouse_sk",
        "cs_item_sk",
        "cs_promo_sk",
        "cs_order_number",
    ],
    "cr": [
        "cr_returned_time_sk",
        "cr_item_sk",
        "cr_refunded_customer_sk",
        "cr_refunded_cdemo_sk",
        "cr_refunded_hdemo_sk",
        "cr_refunded_addr_sk",
        "cr_returning_customer_sk",
        "cr_returning_cdemo_sk",
        "cr_returning_hdemo_sk",
        "cr_returning_addr_sk",
        "cr_call_center_sk",
        "cr_catalog_page_sk",
        "cr_ship_mode_sk",
        "cr_warehouse_sk",
        "cr_reason_sk",
        "cr_order_number",
    ],
    "ws": [
        "ws_sold_time_sk",
        "ws_ship_date_sk",
        "ws_item_sk",
        "ws_bill_customer_sk",
        "ws_bill_cdemo_sk",
        "ws_bill_hdemo_sk",
        "ws_bill_addr_sk",
        "ws_ship_customer_sk",
        "ws_ship_cdemo_sk",
        "ws_ship_hdemo_sk",
        "ws_ship_addr_sk",
        "ws_web_page_sk",
        "ws_web_site_sk",
        "ws_ship_mode_sk",
        "ws_warehouse_sk",
        "ws_promo_sk",
        "ws_order_number",
    ],
    "wr": [
        "wr_returned_time_sk",
        "wr_item_sk",
        "wr_refunded_customer_sk",
        "wr_refunded_cdemo_sk",
        "wr_refunded_hdemo_sk",
        "wr_refunded_addr_sk",
        "wr_returning_customer_sk",
        "wr_returning_cdemo_sk",
        "wr_returning_hdemo_sk",
        "wr_returning_addr_sk",
        "wr_web_page_sk",
        "wr_reason_sk",
        "wr_order_number",
    ],
}
candidates = []
for fourth_name, fourth in activities.items():
    for ws_col in keys["ws"]:
        for fourth_col in keys[fourth_name]:
            label = (
                f"sr>cr>ws>{fourth_name}:customer;returning=bill;{ws_col}={fourth_col}"
            )
            candidates.append(f"""
SELECT DISTINCT e1.sr_customer_sk AS customer_sk
FROM store_returns e1
WHERE EXISTS (SELECT 1 FROM catalog_returns e2
 WHERE e1.sr_customer_sk=e2.cr_refunded_customer_sk AND e1.sr_returned_date_sk<e2.cr_returned_date_sk
 AND EXISTS (SELECT 1 FROM web_sales e3
  WHERE e2.cr_returning_customer_sk=e3.ws_bill_customer_sk AND e2.cr_returned_date_sk<e3.ws_sold_date_sk
  AND EXISTS (SELECT 1 FROM {fourth['table']} e4
   WHERE e3.{ws_col}=e4.{fourth_col} AND e3.ws_sold_date_sk<e4.{fourth['date']})))
/* {label} */
""")
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    """
WITH matched AS ({pattern})
SELECT count(*) FILTER(WHERE habitual_returner=1) matched_positive,
 count(*) FILTER(WHERE habitual_returner=0) matched_negative,
 count(*) matched_total,
 count(*) FILTER(WHERE habitual_returner=1)::DOUBLE/(SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner=1) coverage,
 avg(habitual_returner)::DOUBLE purity
FROM matched JOIN habitual_returner_labels USING(customer_sk)
""",
    pattern=candidates,
    top_k=0.03,
    order_by=[("matched_negative", "asc"), ("coverage", "desc"), ("purity", "desc")],
)
