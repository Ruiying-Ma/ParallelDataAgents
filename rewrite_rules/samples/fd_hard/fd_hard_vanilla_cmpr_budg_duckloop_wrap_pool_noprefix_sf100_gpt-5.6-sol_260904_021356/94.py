import duckdb
from itertools import combinations

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
keys = [
    "ss.ss_sold_time_sk",
    "ss.ss_item_sk",
    "ss.ss_cdemo_sk",
    "ss.ss_hdemo_sk",
    "ss.ss_addr_sk",
    "ss.ss_store_sk",
    "ss.ss_promo_sk",
]
selects = []
for size in (4, 5):
    for combo in combinations(keys, size):
        selects.append(
            ", ".join(f"{column} AS k{index}" for index, column in enumerate(combo, 1))
        )
template = """
WITH grouped AS (
 SELECT d.d_dow, {select_cols}, COUNT(DISTINCT ss.ss_visit_segment) AS target_count, COUNT(*) AS row_count
 FROM store_sales ss JOIN date_dim d ON d.d_date_sk=ss.ss_sold_date_sk
 GROUP BY ALL
)
SELECT COUNT(*) FILTER (WHERE target_count>1) AS violating_groups,
       MAX(target_count) AS max_target_count,
       COUNT(*) FILTER (WHERE row_count>1) AS repeated_groups,
       COALESCE(SUM(row_count) FILTER (WHERE row_count>1),0) AS repeated_rows
FROM grouped
"""
con.loop(
    template,
    select_cols=selects,
    top_k=0.8,
    order_by=[
        ("violating_groups", "asc"),
        ("max_target_count", "asc"),
        ("repeated_rows", "desc"),
    ],
)
