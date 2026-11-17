import duckdb
from activity_config import activities
from sweep_four_cross_forward import keys

candidates = []
for first_name, first in activities.items():
    for first_col in keys[first_name]:
        for sr_col in keys["sr"]:
            label = (
                f"{first_name}>sr>cr>ws:{first_col}={sr_col};customer;returning=bill"
            )
            candidates.append(f"""
SELECT DISTINCT e1.{first['customer']} AS customer_sk
FROM {first['table']} e1
WHERE EXISTS (SELECT 1 FROM store_returns e2
 WHERE e1.{first_col}=e2.{sr_col} AND e1.{first['date']}<e2.sr_returned_date_sk
 AND EXISTS (SELECT 1 FROM catalog_returns e3
  WHERE e2.sr_customer_sk=e3.cr_refunded_customer_sk AND e2.sr_returned_date_sk<e3.cr_returned_date_sk
  AND EXISTS (SELECT 1 FROM web_sales e4
   WHERE e3.cr_returning_customer_sk=e4.ws_bill_customer_sk AND e3.cr_returned_date_sk<e4.ws_sold_date_sk)))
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
    top_k=0.05,
    order_by=[("matched_negative", "asc"), ("coverage", "desc"), ("purity", "desc")],
)
