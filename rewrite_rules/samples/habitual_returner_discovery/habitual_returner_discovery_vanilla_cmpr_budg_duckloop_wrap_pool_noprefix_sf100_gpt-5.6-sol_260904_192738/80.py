import duckdb
from activity_config import activities
from all_key_config import keys

candidates = []
for left_name, left in activities.items():
    for right_name, right in activities.items():
        for left_col in keys[left_name]:
            for right_col in keys[right_name]:
                label = f"{left_name}>{right_name}:{left_col}={right_col}"
                candidates.append(f"""
SELECT DISTINCT e1.{left['customer']} AS customer_sk
FROM {left['table']} e1
WHERE EXISTS (SELECT 1 FROM {right['table']} e2
 WHERE e1.{left_col}=e2.{right_col} AND e1.{left['date']}<e2.{right['date']})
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
    top_k=0.01,
    order_by=[("matched_negative", "asc"), ("coverage", "desc"), ("purity", "desc")],
)
