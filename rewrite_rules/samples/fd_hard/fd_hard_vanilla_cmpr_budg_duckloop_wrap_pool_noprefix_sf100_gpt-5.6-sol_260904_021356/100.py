import duckdb
from itertools import combinations

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
columns = [
    "ss.ss_quantity",
    "ss.ss_wholesale_cost",
    "ss.ss_list_price",
    "ss.ss_sales_price",
    "ss.ss_ext_discount_amt",
    "ss.ss_ext_sales_price",
    "ss.ss_ext_wholesale_cost",
    "ss.ss_ext_list_price",
    "ss.ss_ext_tax",
    "ss.ss_coupon_amt",
    "ss.ss_net_paid",
    "ss.ss_net_paid_inc_tax",
    "ss.ss_net_profit",
]
selects = []
for size in (3, 4):
    for combo in combinations(columns, size):
        selects.append(", ".join(combo))
template = """
WITH grouped AS (
 SELECT {cols}, COUNT(DISTINCT ss.ss_visit_segment) AS target_count
 FROM store_sales ss GROUP BY {cols}
)
SELECT COUNT(*) FILTER (WHERE target_count>1) AS violating_groups,
       MAX(target_count) AS max_target_count,
       COUNT(*) AS determinant_groups
FROM grouped
"""
con.loop(
    template,
    cols=selects,
    top_k=0.03,
    order_by=[
        ("violating_groups", "asc"),
        ("max_target_count", "asc"),
        ("determinant_groups", "asc"),
    ],
)
