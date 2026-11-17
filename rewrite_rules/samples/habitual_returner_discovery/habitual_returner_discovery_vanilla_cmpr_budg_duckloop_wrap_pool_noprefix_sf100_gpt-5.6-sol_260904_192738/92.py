import duckdb
from activity_config import activities
from all_key_config import keys

candidates = []
for third_name, third in activities.items():
    for ws_col in keys["ws"]:
        for third_col in keys[third_name]:
            label = f"cr>ws>{third_name}:cr_returning_customer_sk=ws_bill_customer_sk;{ws_col}={third_col}"
            candidates.append(f"""
SELECT DISTINCT e1.cr_refunded_customer_sk AS customer_sk
FROM catalog_returns e1
WHERE EXISTS (SELECT 1 FROM web_sales e2
 WHERE e1.cr_returning_customer_sk=e2.ws_bill_customer_sk AND e1.cr_returned_date_sk<e2.ws_sold_date_sk
 AND EXISTS (SELECT 1 FROM {third['table']} e3
  WHERE e2.{ws_col}=e3.{third_col} AND e2.ws_sold_date_sk<e3.{third['date']}))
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
