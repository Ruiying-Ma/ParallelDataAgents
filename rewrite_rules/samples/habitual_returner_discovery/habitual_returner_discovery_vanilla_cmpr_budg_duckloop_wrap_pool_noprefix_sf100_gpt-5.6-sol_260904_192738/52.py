import duckdb
from activity_config import activities

return_names = {"sr", "cr", "wr"}
candidates = []
for first_name, first in activities.items():
    for second_name, second in activities.items():
        for third_name, third in activities.items():
            if (
                sum(
                    name in return_names
                    for name in (first_name, second_name, third_name)
                )
                < 2
            ):
                continue
            for first_col in first["roles"]["customer"]:
                for second_col_a in second["roles"]["customer"]:
                    for second_col_b in second["roles"]["customer"]:
                        for third_col in third["roles"]["customer"]:
                            label = (
                                f"{first_name}>{second_name}>{third_name}:"
                                f"{first_col}={second_col_a};{second_col_b}={third_col}"
                            )
                            candidates.append(f"""
SELECT DISTINCT e1.{first['customer']} AS customer_sk
FROM {first['table']} e1
WHERE EXISTS (
 SELECT 1 FROM {second['table']} e2
 WHERE e1.{first_col} = e2.{second_col_a}
   AND e1.{first['date']} < e2.{second['date']}
   AND EXISTS (
    SELECT 1 FROM {third['table']} e3
    WHERE e2.{second_col_b} = e3.{third_col}
      AND e2.{second['date']} < e3.{third['date']}
   )
)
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
    top_k=0.03,
    order_by=[("matched_negative", "asc"), ("coverage", "desc"), ("purity", "desc")],
)
