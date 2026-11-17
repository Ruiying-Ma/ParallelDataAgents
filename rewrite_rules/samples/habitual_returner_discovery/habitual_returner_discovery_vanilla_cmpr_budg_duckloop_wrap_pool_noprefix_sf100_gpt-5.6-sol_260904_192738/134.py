import duckdb
from activity_config import activities
from all_key_config import keys

candidates = []
for fourth_name, fourth in activities.items():
    for ws_col in keys["ws"]:
        for fourth_col in keys[fourth_name]:
            label = f"cs>cr>ws>{fourth_name}:order;returning=bill;{ws_col}={fourth_col}"
            candidates.append(f"""
SELECT DISTINCT e1.cs_bill_customer_sk customer_sk FROM catalog_sales e1
WHERE EXISTS(SELECT 1 FROM catalog_returns e2 WHERE e1.cs_order_number=e2.cr_order_number AND e1.cs_sold_date_sk<e2.cr_returned_date_sk
 AND EXISTS(SELECT 1 FROM web_sales e3 WHERE e2.cr_returning_customer_sk=e3.ws_bill_customer_sk AND e2.cr_returned_date_sk<e3.ws_sold_date_sk
  AND EXISTS(SELECT 1 FROM {fourth['table']} e4 WHERE e3.{ws_col}=e4.{fourth_col} AND e3.ws_sold_date_sk<e4.{fourth['date']})))
/* {label} */
""")
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    """
WITH matched AS ({pattern}), totals AS (SELECT count(*) FILTER(WHERE habitual_returner=1) positives FROM habitual_returner_labels)
SELECT count(*) FILTER(WHERE habitual_returner=1) matched_positive,
count(*) FILTER(WHERE habitual_returner=0) matched_negative,count(*) matched_total,
(SELECT positives FROM totals)-count(*) FILTER(WHERE habitual_returner=1)+count(*) FILTER(WHERE habitual_returner=0) errors,
count(*) FILTER(WHERE habitual_returner=1)::DOUBLE/(SELECT positives FROM totals) coverage,
avg(habitual_returner)::DOUBLE purity FROM matched JOIN habitual_returner_labels USING(customer_sk)
""",
    pattern=candidates,
    top_k=0.03,
    order_by=[("errors", "asc"), ("matched_negative", "asc"), ("coverage", "desc")],
)
