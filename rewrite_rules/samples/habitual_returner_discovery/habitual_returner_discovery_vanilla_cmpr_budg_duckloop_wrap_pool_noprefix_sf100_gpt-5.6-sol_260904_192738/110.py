import duckdb

patterns = [
    """SELECT DISTINCT e1.sr_customer_sk customer_sk FROM store_returns e1
JOIN catalog_returns e2 ON e1.sr_customer_sk=e2.cr_refunded_customer_sk AND e1.sr_returned_date_sk<e2.cr_returned_date_sk
JOIN web_sales e3 ON e2.cr_returning_customer_sk=e3.ws_bill_customer_sk AND e2.cr_returned_date_sk<e3.ws_sold_date_sk
/* sr>cr>ws */""",
    """SELECT DISTINCT e1.cr_refunded_customer_sk customer_sk FROM catalog_returns e1
JOIN web_sales e2 ON e1.cr_returning_customer_sk=e2.ws_bill_customer_sk AND e1.cr_returned_date_sk<e2.ws_sold_date_sk
/* cr>ws */""",
    """SELECT DISTINCT e1.cs_bill_customer_sk customer_sk FROM catalog_sales e1
JOIN catalog_returns e2 ON e1.cs_order_number=e2.cr_order_number AND e1.cs_sold_date_sk<e2.cr_returned_date_sk
JOIN web_sales e3 ON e2.cr_returning_customer_sk=e3.ws_bill_customer_sk AND e2.cr_returned_date_sk<e3.ws_sold_date_sk
/* cs>cr>ws */""",
]
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    """
WITH matched AS ({pattern}) SELECT count(*) FILTER(WHERE habitual_returner=1) matched_positive,
count(*) FILTER(WHERE habitual_returner=0) matched_negative,count(*) matched_total,
count(*) FILTER(WHERE habitual_returner=1)::DOUBLE/(SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner=1) coverage,
avg(habitual_returner)::DOUBLE purity FROM matched JOIN habitual_returner_labels USING(customer_sk)
""",
    pattern=patterns,
    order_by=[("matched_negative", "asc"), ("coverage", "desc")],
)
