import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
expressions = [
    "ss.ss_sold_date_sk",
    "ss.ss_sold_time_sk",
    "ss.ss_item_sk",
    "ss.ss_customer_sk",
    "ss.ss_cdemo_sk",
    "ss.ss_hdemo_sk",
    "ss.ss_addr_sk",
    "ss.ss_store_sk",
    "ss.ss_promo_sk",
    "ss.ss_ticket_number",
]
template = """
WITH grouped AS (
 SELECT d.d_dow, {expression} AS entity_key,
        COUNT(DISTINCT ss.ss_visit_segment) AS target_count,
        COUNT(*) AS row_count
 FROM store_sales ss JOIN date_dim d ON d.d_date_sk=ss.ss_sold_date_sk
 GROUP BY d.d_dow,{expression}
)
SELECT COUNT(*) FILTER (WHERE target_count>1) AS violating_groups,
       MAX(target_count) AS max_target_count,
       COUNT(*) FILTER (WHERE row_count>1) AS repeated_groups,
       COUNT(*) AS determinant_groups
FROM grouped
"""
con.loop(
    template,
    expression=expressions,
    top_k=0.8,
    order_by=[
        ("violating_groups", "asc"),
        ("max_target_count", "asc"),
        ("repeated_groups", "desc"),
    ],
)
