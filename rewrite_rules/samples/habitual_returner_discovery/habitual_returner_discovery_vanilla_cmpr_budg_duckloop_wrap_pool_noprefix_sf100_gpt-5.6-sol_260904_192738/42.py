import duckdb
from sweep_pairs import activities

candidates = []
cr = activities["cr"]
ws = activities["ws"]

# Extend the strong catalog-return -> later web-sale edge forward.
for third_name, third in activities.items():
    for role in sorted(set(ws["roles"]) & set(third["roles"])):
        for ws_col in ws["roles"][role]:
            for third_col in third["roles"][role]:
                label = f"cr>ws>{third_name}:cr_returning_customer_sk=ws_bill_customer_sk;{ws_col}={third_col}"
                candidates.append(f"""
SELECT DISTINCT e1.cr_refunded_customer_sk AS customer_sk
FROM catalog_returns e1
JOIN web_sales e2
  ON e1.cr_returning_customer_sk = e2.ws_bill_customer_sk
 AND e1.cr_returned_date_sk < e2.ws_sold_date_sk
JOIN {third['table']} e3
  ON e2.{ws_col} = e3.{third_col}
 AND e2.ws_sold_date_sk < e3.{third['date']}
/* {label} */
""")

# Extend backward; first event determines the labelled customer.
for first_name, first in activities.items():
    for role in sorted(set(first["roles"]) & set(cr["roles"])):
        for first_col in first["roles"][role]:
            for cr_col in cr["roles"][role]:
                label = f"{first_name}>cr>ws:{first_col}={cr_col};cr_returning_customer_sk=ws_bill_customer_sk"
                candidates.append(f"""
SELECT DISTINCT e1.{first['customer']} AS customer_sk
FROM {first['table']} e1
JOIN catalog_returns e2
  ON e1.{first_col} = e2.{cr_col}
 AND e1.{first['date']} < e2.cr_returned_date_sk
JOIN web_sales e3
  ON e2.cr_returning_customer_sk = e3.ws_bill_customer_sk
 AND e2.cr_returned_date_sk < e3.ws_sold_date_sk
/* {label} */
""")

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
con.loop(
    """
WITH matched AS ({pattern})
SELECT
 count(*) FILTER (WHERE l.habitual_returner=1) AS matched_positive,
 count(*) FILTER (WHERE l.habitual_returner=0) AS matched_negative,
 count(*) AS matched_total,
 count(*) FILTER (WHERE l.habitual_returner=1)::DOUBLE /
   (SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner=1) AS coverage,
 avg(l.habitual_returner)::DOUBLE AS purity
FROM matched m JOIN habitual_returner_labels l USING(customer_sk)
""",
    pattern=candidates,
    top_k=0.15,
    order_by=[("matched_negative", "asc"), ("coverage", "desc"), ("purity", "desc")],
)
