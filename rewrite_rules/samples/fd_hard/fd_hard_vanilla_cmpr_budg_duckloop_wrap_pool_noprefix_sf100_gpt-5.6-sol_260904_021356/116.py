import duckdb
from itertools import combinations

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=4)
pool = [
    "t.t_hour",
    "t.t_shift",
    "t.t_meal_time",
    "cd.cd_gender",
    "cd.cd_marital_status",
    "cd.cd_education_status",
    "cd.cd_credit_rating",
    "cd.cd_dep_count",
    "cd.cd_dep_employed_count",
    "cd.cd_dep_college_count",
    "hd.hd_buy_potential",
    "hd.hd_dep_count",
    "hd.hd_vehicle_count",
    "i.i_category",
    "i.i_size",
    "i.i_container",
    "s.s_state",
    "s.s_geography_class",
    "p.p_purpose",
    "ca.ca_location_type",
    "ss.ss_quantity",
]
sets = []
for size in (1, 2, 3):
    sets.extend(", ".join(combo) for combo in combinations(pool, size))
template = """
WITH grouped AS (
 SELECT d.d_dow, {cols}, COUNT(DISTINCT ss.ss_visit_segment) AS target_count
 FROM store_sales ss
 LEFT JOIN date_dim d ON d.d_date_sk=ss.ss_sold_date_sk
 LEFT JOIN time_dim t ON t.t_time_sk=ss.ss_sold_time_sk
 LEFT JOIN customer_demographics cd ON cd.cd_demo_sk=ss.ss_cdemo_sk
 LEFT JOIN household_demographics hd ON hd.hd_demo_sk=ss.ss_hdemo_sk
 LEFT JOIN item i ON i.i_item_sk=ss.ss_item_sk
 LEFT JOIN store s ON s.s_store_sk=ss.ss_store_sk
 LEFT JOIN promotion p ON p.p_promo_sk=ss.ss_promo_sk
 LEFT JOIN customer_address ca ON ca.ca_address_sk=ss.ss_addr_sk
 GROUP BY ALL
)
SELECT COUNT(*) FILTER (WHERE target_count>1) AS violating_groups,
       MAX(target_count) AS max_target_count,
       COUNT(*) AS determinant_groups
FROM grouped
"""
con.loop(
    template,
    cols=sets,
    top_k=0.02,
    order_by=[
        ("violating_groups", "asc"),
        ("max_target_count", "asc"),
        ("determinant_groups", "asc"),
    ],
)
