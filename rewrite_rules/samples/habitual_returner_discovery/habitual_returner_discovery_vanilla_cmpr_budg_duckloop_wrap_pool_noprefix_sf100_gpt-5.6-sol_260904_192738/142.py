import duckdb
from activity_config import activities
from all_key_config import keys

candidates = []
for first_name, first in activities.items():
    for first_col in keys[first_name]:
        for cs_col in keys["cs"]:
            label = f"{first_name}>cs>cr>ws:{first_col}={cs_col};order;returning=bill"
            candidates.append(f"""
SELECT DISTINCT e1.{first['customer']} customer_sk FROM {first['table']} e1
WHERE EXISTS(SELECT 1 FROM catalog_sales e2 WHERE e1.{first_col}=e2.{cs_col} AND e1.{first['date']}<e2.cs_sold_date_sk
 AND EXISTS(SELECT 1 FROM catalog_returns e3 WHERE e2.cs_order_number=e3.cr_order_number AND e2.cs_sold_date_sk<e3.cr_returned_date_sk
  AND EXISTS(SELECT 1 FROM web_sales e4 WHERE e3.cr_returning_customer_sk=e4.ws_bill_customer_sk AND e3.cr_returned_date_sk<e4.ws_sold_date_sk)))
/* {label} */
""")
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    """
WITH matched AS ({pattern}), totals AS(SELECT count(*) FILTER(WHERE habitual_returner=1) positives FROM habitual_returner_labels)
SELECT count(*) FILTER(WHERE habitual_returner=1) matched_positive,count(*) FILTER(WHERE habitual_returner=0) matched_negative,count(*) matched_total,
(SELECT positives FROM totals)-count(*) FILTER(WHERE habitual_returner=1)+count(*) FILTER(WHERE habitual_returner=0) errors,
count(*) FILTER(WHERE habitual_returner=1)::DOUBLE/(SELECT positives FROM totals) coverage,avg(habitual_returner)::DOUBLE purity
FROM matched JOIN habitual_returner_labels USING(customer_sk)
""",
    pattern=candidates,
    top_k=0.03,
    order_by=[("errors", "asc"), ("matched_negative", "asc"), ("coverage", "desc")],
)
