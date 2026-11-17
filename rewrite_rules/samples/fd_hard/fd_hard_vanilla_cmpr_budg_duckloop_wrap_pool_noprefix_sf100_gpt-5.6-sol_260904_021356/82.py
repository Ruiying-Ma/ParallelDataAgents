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
pairs = [list(x) for x in combinations(keys, 2)]
# Encode each pair as one loop variable to avoid a Cartesian sweep.
selects = [f"{a} AS a, {b} AS b" for a, b in pairs]
groups = [f"{a}, {b}" for a, b in pairs]
specs = [f"{select}|{group}" for select, group in zip(selects, groups)]
template = """
WITH grouped AS (
 SELECT d.d_dow, {spec} , COUNT(DISTINCT ss.ss_visit_segment) AS target_count, COUNT(*) AS row_count
 FROM store_sales ss JOIN date_dim d ON d.d_date_sk=ss.ss_sold_date_sk
 GROUP BY d.d_dow, {spec}
)
SELECT COUNT(*) FILTER (WHERE target_count>1) AS violating_groups,
       MAX(target_count) AS max_target_count,
       COUNT(*) FILTER (WHERE row_count>1) AS repeated_groups,
       SUM(row_count) FILTER (WHERE row_count>1) AS repeated_rows
FROM grouped
"""
# Replace the delimiter with a harmless repeated column list: SELECT needs aliases, GROUP BY can use positions.
template = """
WITH grouped AS (
 SELECT d.d_dow, {select_cols}, COUNT(DISTINCT ss.ss_visit_segment) AS target_count, COUNT(*) AS row_count
 FROM store_sales ss JOIN date_dim d ON d.d_date_sk=ss.ss_sold_date_sk
 GROUP BY 1,2,3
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
    top_k=0.75,
    order_by=[
        ("violating_groups", "asc"),
        ("max_target_count", "asc"),
        ("repeated_rows", "desc"),
    ],
)
