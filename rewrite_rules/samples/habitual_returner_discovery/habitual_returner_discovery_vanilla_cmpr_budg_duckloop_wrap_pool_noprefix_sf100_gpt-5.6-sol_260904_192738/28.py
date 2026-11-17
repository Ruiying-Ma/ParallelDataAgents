import duckdb

activities = {
    "ss": {
        "table": "store_sales",
        "date": "ss_sold_date_sk",
        "customer": "ss_customer_sk",
        "roles": {
            "customer": ["ss_customer_sk"],
            "cdemo": ["ss_cdemo_sk"],
            "hdemo": ["ss_hdemo_sk"],
            "addr": ["ss_addr_sk"],
            "item": ["ss_item_sk"],
            "store": ["ss_store_sk"],
            "promo": ["ss_promo_sk"],
            "transaction": ["ss_ticket_number"],
        },
    },
    "sr": {
        "table": "store_returns",
        "date": "sr_returned_date_sk",
        "customer": "sr_customer_sk",
        "roles": {
            "customer": ["sr_customer_sk"],
            "cdemo": ["sr_cdemo_sk"],
            "hdemo": ["sr_hdemo_sk"],
            "addr": ["sr_addr_sk"],
            "item": ["sr_item_sk"],
            "store": ["sr_store_sk"],
            "reason": ["sr_reason_sk"],
            "transaction": ["sr_ticket_number"],
        },
    },
    "cs": {
        "table": "catalog_sales",
        "date": "cs_sold_date_sk",
        "customer": "cs_bill_customer_sk",
        "roles": {
            "customer": ["cs_bill_customer_sk", "cs_ship_customer_sk"],
            "cdemo": ["cs_bill_cdemo_sk", "cs_ship_cdemo_sk"],
            "hdemo": ["cs_bill_hdemo_sk", "cs_ship_hdemo_sk"],
            "addr": ["cs_bill_addr_sk", "cs_ship_addr_sk"],
            "item": ["cs_item_sk"],
            "call_center": ["cs_call_center_sk"],
            "catalog_page": ["cs_catalog_page_sk"],
            "ship_mode": ["cs_ship_mode_sk"],
            "warehouse": ["cs_warehouse_sk"],
            "promo": ["cs_promo_sk"],
            "transaction": ["cs_order_number"],
        },
    },
    "cr": {
        "table": "catalog_returns",
        "date": "cr_returned_date_sk",
        "customer": "cr_refunded_customer_sk",
        "roles": {
            "customer": ["cr_refunded_customer_sk", "cr_returning_customer_sk"],
            "cdemo": ["cr_refunded_cdemo_sk", "cr_returning_cdemo_sk"],
            "hdemo": ["cr_refunded_hdemo_sk", "cr_returning_hdemo_sk"],
            "addr": ["cr_refunded_addr_sk", "cr_returning_addr_sk"],
            "item": ["cr_item_sk"],
            "call_center": ["cr_call_center_sk"],
            "catalog_page": ["cr_catalog_page_sk"],
            "ship_mode": ["cr_ship_mode_sk"],
            "warehouse": ["cr_warehouse_sk"],
            "reason": ["cr_reason_sk"],
            "transaction": ["cr_order_number"],
        },
    },
    "ws": {
        "table": "web_sales",
        "date": "ws_sold_date_sk",
        "customer": "ws_bill_customer_sk",
        "roles": {
            "customer": ["ws_bill_customer_sk", "ws_ship_customer_sk"],
            "cdemo": ["ws_bill_cdemo_sk", "ws_ship_cdemo_sk"],
            "hdemo": ["ws_bill_hdemo_sk", "ws_ship_hdemo_sk"],
            "addr": ["ws_bill_addr_sk", "ws_ship_addr_sk"],
            "item": ["ws_item_sk"],
            "web_page": ["ws_web_page_sk"],
            "ship_mode": ["ws_ship_mode_sk"],
            "warehouse": ["ws_warehouse_sk"],
            "promo": ["ws_promo_sk"],
            "transaction": ["ws_order_number"],
        },
    },
    "wr": {
        "table": "web_returns",
        "date": "wr_returned_date_sk",
        "customer": "wr_refunded_customer_sk",
        "roles": {
            "customer": ["wr_refunded_customer_sk", "wr_returning_customer_sk"],
            "cdemo": ["wr_refunded_cdemo_sk", "wr_returning_cdemo_sk"],
            "hdemo": ["wr_refunded_hdemo_sk", "wr_returning_hdemo_sk"],
            "addr": ["wr_refunded_addr_sk", "wr_returning_addr_sk"],
            "item": ["wr_item_sk"],
            "web_page": ["wr_web_page_sk"],
            "reason": ["wr_reason_sk"],
            "transaction": ["wr_order_number"],
        },
    },
}

candidates = []
for left_name, left in activities.items():
    for right_name, right in activities.items():
        for role in sorted(set(left["roles"]) & set(right["roles"])):
            for left_col in left["roles"][role]:
                for right_col in right["roles"][role]:
                    label = f"{left_name}>{right_name}:{left_col}={right_col}"
                    candidates.append(f"""
SELECT DISTINCT e1.{left['customer']} AS customer_sk
FROM {left['table']} e1
JOIN {right['table']} e2
  ON e1.{left_col} = e2.{right_col}
 AND e1.{left['date']} < e2.{right['date']}
/* {label} */
""")

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    """
WITH matched AS ({pattern})
SELECT
    count(*) FILTER (WHERE l.habitual_returner = 1) AS matched_positive,
    count(*) FILTER (WHERE l.habitual_returner = 0) AS matched_negative,
    count(*) AS matched_total,
    count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE
      / (SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner = 1) AS coverage,
    avg(l.habitual_returner)::DOUBLE AS purity
FROM matched m
JOIN habitual_returner_labels l USING (customer_sk)
""",
    pattern=candidates,
    top_k=0.03,
    order_by=[("matched_negative", "asc"), ("coverage", "desc"), ("purity", "desc")],
)
