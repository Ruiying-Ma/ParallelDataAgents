import duckdb
from activity_config import activities

sr = activities["sr"]
cr = activities["cr"]
ws = activities["ws"]
candidates = []
# Forward extensions of sr -> cr -> ws.
for fourth_name, fourth in activities.items():
    for role in sorted(set(ws["roles"]) & set(fourth["roles"])):
        for ws_col in ws["roles"][role]:
            for fourth_col in fourth["roles"][role]:
                label = f"sr>cr>ws>{fourth_name}:customer;returning=bill;{ws_col}={fourth_col}"
                candidates.append(f"""
SELECT DISTINCT e1.sr_customer_sk AS customer_sk
FROM store_returns e1
WHERE EXISTS (
 SELECT 1 FROM catalog_returns e2
 WHERE e1.sr_customer_sk=e2.cr_refunded_customer_sk
  AND e1.sr_returned_date_sk<e2.cr_returned_date_sk
  AND EXISTS (
   SELECT 1 FROM web_sales e3
   WHERE e2.cr_returning_customer_sk=e3.ws_bill_customer_sk
    AND e2.cr_returned_date_sk<e3.ws_sold_date_sk
    AND EXISTS (
     SELECT 1 FROM {fourth['table']} e4
     WHERE e3.{ws_col}=e4.{fourth_col}
      AND e3.ws_sold_date_sk<e4.{fourth['date']}
    )
  )
)
/* {label} */
""")
# Backward extensions.
for first_name, first in activities.items():
    for role in sorted(set(first["roles"]) & set(sr["roles"])):
        for first_col in first["roles"][role]:
            for sr_col in sr["roles"][role]:
                label = f"{first_name}>sr>cr>ws:{first_col}={sr_col};customer;returning=bill"
                candidates.append(f"""
SELECT DISTINCT e1.{first['customer']} AS customer_sk
FROM {first['table']} e1
WHERE EXISTS (
 SELECT 1 FROM store_returns e2
 WHERE e1.{first_col}=e2.{sr_col}
  AND e1.{first['date']}<e2.sr_returned_date_sk
  AND EXISTS (
   SELECT 1 FROM catalog_returns e3
   WHERE e2.sr_customer_sk=e3.cr_refunded_customer_sk
    AND e2.sr_returned_date_sk<e3.cr_returned_date_sk
    AND EXISTS (
     SELECT 1 FROM web_sales e4
     WHERE e3.cr_returning_customer_sk=e4.ws_bill_customer_sk
      AND e3.cr_returned_date_sk<e4.ws_sold_date_sk
    )
  )
)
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
    top_k=0.15,
    order_by=[("matched_negative", "asc"), ("coverage", "desc"), ("purity", "desc")],
)
