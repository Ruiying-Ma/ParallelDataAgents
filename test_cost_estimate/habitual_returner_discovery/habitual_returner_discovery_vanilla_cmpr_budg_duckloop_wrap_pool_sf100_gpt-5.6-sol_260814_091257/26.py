import duckdb

TABLES = {
    "ss": {
        "table": "store_sales", "date": "ss_sold_date_sk",
        "customers": ["ss_customer_sk"],
        "keys": {
            "customer": ["ss_customer_sk"], "cdemo": ["ss_cdemo_sk"],
            "hdemo": ["ss_hdemo_sk"], "addr": ["ss_addr_sk"],
            "item": ["ss_item_sk"], "store": ["ss_store_sk"],
            "transaction": ["ss_ticket_number"], "promo": ["ss_promo_sk"],
        },
    },
    "sr": {
        "table": "store_returns", "date": "sr_returned_date_sk",
        "customers": ["sr_customer_sk"],
        "keys": {
            "customer": ["sr_customer_sk"], "cdemo": ["sr_cdemo_sk"],
            "hdemo": ["sr_hdemo_sk"], "addr": ["sr_addr_sk"],
            "item": ["sr_item_sk"], "store": ["sr_store_sk"],
            "transaction": ["sr_ticket_number"], "reason": ["sr_reason_sk"],
        },
    },
    "cs": {
        "table": "catalog_sales", "date": "cs_sold_date_sk",
        "customers": ["cs_bill_customer_sk", "cs_ship_customer_sk"],
        "keys": {
            "customer": ["cs_bill_customer_sk", "cs_ship_customer_sk"],
            "cdemo": ["cs_bill_cdemo_sk", "cs_ship_cdemo_sk"],
            "hdemo": ["cs_bill_hdemo_sk", "cs_ship_hdemo_sk"],
            "addr": ["cs_bill_addr_sk", "cs_ship_addr_sk"],
            "item": ["cs_item_sk"], "call_center": ["cs_call_center_sk"],
            "catalog_page": ["cs_catalog_page_sk"], "ship_mode": ["cs_ship_mode_sk"],
            "warehouse": ["cs_warehouse_sk"], "transaction": ["cs_order_number"],
            "promo": ["cs_promo_sk"],
        },
    },
    "cr": {
        "table": "catalog_returns", "date": "cr_returned_date_sk",
        "customers": ["cr_refunded_customer_sk", "cr_returning_customer_sk"],
        "keys": {
            "customer": ["cr_refunded_customer_sk", "cr_returning_customer_sk"],
            "cdemo": ["cr_refunded_cdemo_sk", "cr_returning_cdemo_sk"],
            "hdemo": ["cr_refunded_hdemo_sk", "cr_returning_hdemo_sk"],
            "addr": ["cr_refunded_addr_sk", "cr_returning_addr_sk"],
            "item": ["cr_item_sk"], "call_center": ["cr_call_center_sk"],
            "catalog_page": ["cr_catalog_page_sk"], "ship_mode": ["cr_ship_mode_sk"],
            "warehouse": ["cr_warehouse_sk"], "transaction": ["cr_order_number"],
            "reason": ["cr_reason_sk"],
        },
    },
    "ws": {
        "table": "web_sales", "date": "ws_sold_date_sk",
        "customers": ["ws_bill_customer_sk", "ws_ship_customer_sk"],
        "keys": {
            "customer": ["ws_bill_customer_sk", "ws_ship_customer_sk"],
            "cdemo": ["ws_bill_cdemo_sk", "ws_ship_cdemo_sk"],
            "hdemo": ["ws_bill_hdemo_sk", "ws_ship_hdemo_sk"],
            "addr": ["ws_bill_addr_sk", "ws_ship_addr_sk"],
            "item": ["ws_item_sk"], "web_page": ["ws_web_page_sk"],
            "ship_mode": ["ws_ship_mode_sk"], "warehouse": ["ws_warehouse_sk"],
            "transaction": ["ws_order_number"], "promo": ["ws_promo_sk"],
        },
    },
    "wr": {
        "table": "web_returns", "date": "wr_returned_date_sk",
        "customers": ["wr_refunded_customer_sk", "wr_returning_customer_sk"],
        "keys": {
            "customer": ["wr_refunded_customer_sk", "wr_returning_customer_sk"],
            "cdemo": ["wr_refunded_cdemo_sk", "wr_returning_cdemo_sk"],
            "hdemo": ["wr_refunded_hdemo_sk", "wr_returning_hdemo_sk"],
            "addr": ["wr_refunded_addr_sk", "wr_returning_addr_sk"],
            "item": ["wr_item_sk"], "web_page": ["wr_web_page_sk"],
            "transaction": ["wr_order_number"], "reason": ["wr_reason_sk"],
        },
    },
}

queries = []
for left_name, left in TABLES.items():
    for right_name, right in TABLES.items():
        for category in sorted(set(left["keys"]) & set(right["keys"])):
            for left_key in left["keys"][category]:
                for right_key in right["keys"][category]:
                    for customer_col in left["customers"]:
                        candidate = f"{left_name}.{customer_col}->{right_name}:{category}:{left_key}={right_key}"
                        queries.append(
                            f"""
                            WITH matched AS (
                                SELECT DISTINCT e1.{customer_col} AS customer_sk
                                FROM {left['table']} e1
                                JOIN {right['table']} e2
                                  ON e1.{left_key} = e2.{right_key}
                                 AND e1.{left['date']} < e2.{right['date']}
                            )
                            SELECT '{candidate}' AS candidate,
                                   count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE
                                     / nullif((SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner = 1), 0) AS coverage,
                                   count(*) FILTER (WHERE l.habitual_returner = 0) AS false_positives,
                                   avg(l.habitual_returner)::DOUBLE AS purity
                            FROM habitual_returner_labels l
                            LEFT JOIN matched m USING (customer_sk)
                            WHERE m.customer_sk IS NOT NULL
                            """
                        )

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)
con.loop(
    "{query}",
    query=queries,
    prefix="habitual_returner_labels",
    top_k=0.03,
    order_by=[("coverage", "desc"), ("false_positives", "asc"), ("purity", "desc")],
)
