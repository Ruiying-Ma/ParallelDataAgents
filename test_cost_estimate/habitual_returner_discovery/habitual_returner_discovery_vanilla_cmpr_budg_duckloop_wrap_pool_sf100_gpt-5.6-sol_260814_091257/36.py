import pandas as pd
import duckdb
from activity_meta import TABLES

prefixes = pd.read_csv("091537.csv")
prefixes = prefixes[prefixes["coverage"] == 1.0]["candidate"].tolist()

queries = []
for prefix in prefixes:
    left_part, rest = prefix.split("->", 1)
    left_name, customer_col = left_part.split(".", 1)
    middle_name, category, equality = rest.split(":", 2)
    left_key, middle_key = equality.split("=", 1)
    left = TABLES[left_name]
    middle = TABLES[middle_name]
    for right_name, right in TABLES.items():
        for next_category in sorted(set(middle["keys"]) & set(right["keys"])):
            for middle_next_key in middle["keys"][next_category]:
                for right_key in right["keys"][next_category]:
                    candidate = (
                        f"{prefix}->{right_name}:{next_category}:"
                        f"{middle_next_key}={right_key}"
                    )
                    queries.append(
                        f"""
                        WITH matched AS (
                            SELECT DISTINCT e1.{customer_col} AS customer_sk
                            FROM {left['table']} e1
                            WHERE EXISTS (
                                SELECT 1
                                FROM {middle['table']} e2
                                WHERE e1.{left_key} = e2.{middle_key}
                                  AND e1.{left['date']} < e2.{middle['date']}
                                  AND EXISTS (
                                      SELECT 1
                                      FROM {right['table']} e3
                                      WHERE e2.{middle_next_key} = e3.{right_key}
                                        AND e2.{middle['date']} < e3.{right['date']}
                                  )
                            )
                        )
                        SELECT '{candidate}' AS candidate,
                               count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE
                                 / nullif((SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner = 1), 0) AS coverage,
                               count(*) FILTER (WHERE l.habitual_returner = 0) AS false_positives,
                               avg(l.habitual_returner)::DOUBLE AS purity
                        FROM habitual_returner_labels l
                        JOIN matched m USING (customer_sk)
                        """
                    )

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="4GB", threads=4)
con.loop(
    "{query}",
    query=queries,
    prefix="habitual_returner_labels",
    top_k=0.01,
    order_by=[("coverage", "desc"), ("false_positives", "asc"), ("purity", "desc")],
)
