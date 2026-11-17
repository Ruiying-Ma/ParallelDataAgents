import duckdb
from activity_meta import TABLES

prefixes = [
    {
        "names": ["cs", "cr", "ws"],
        "customer": "cs_bill_customer_sk",
        "links": [
            ("cs_order_number", "cr_order_number"),
            ("cr_returning_customer_sk", "ws_bill_customer_sk"),
        ],
        "label": "cs.cs_bill_customer_sk->cr:transaction:cs_order_number=cr_order_number->ws:customer:cr_returning_customer_sk=ws_bill_customer_sk",
    },
    {
        "names": ["sr", "cs", "cr"],
        "customer": "sr_customer_sk",
        "links": [
            ("sr_customer_sk", "cs_bill_customer_sk"),
            ("cs_order_number", "cr_order_number"),
        ],
        "label": "sr.sr_customer_sk->cs:customer:sr_customer_sk=cs_bill_customer_sk->cr:transaction:cs_order_number=cr_order_number",
    },
]

queries = []
for prefix in prefixes:
    first, middle, last = [TABLES[name] for name in prefix["names"]]
    first_left, first_right = prefix["links"][0]
    second_left, second_right = prefix["links"][1]
    last_name = prefix["names"][-1]
    for right_name, right in TABLES.items():
        for category in sorted(set(last["keys"]) & set(right["keys"])):
            for last_key in last["keys"][category]:
                for right_key in right["keys"][category]:
                    candidate = f"{prefix['label']}->{right_name}:{category}:{last_key}={right_key}"
                    queries.append(
                        f"""
                        WITH matched AS (
                            SELECT DISTINCT e1.{prefix['customer']} AS customer_sk
                            FROM {first['table']} e1
                            WHERE EXISTS (
                                SELECT 1 FROM {middle['table']} e2
                                WHERE e1.{first_left} = e2.{first_right}
                                  AND e1.{first['date']} < e2.{middle['date']}
                                  AND EXISTS (
                                      SELECT 1 FROM {last['table']} e3
                                      WHERE e2.{second_left} = e3.{second_right}
                                        AND e2.{middle['date']} < e3.{last['date']}
                                        AND EXISTS (
                                            SELECT 1 FROM {right['table']} e4
                                            WHERE e3.{last_key} = e4.{right_key}
                                              AND e3.{last['date']} < e4.{right['date']}
                                        )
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
    top_k=0.1,
    order_by=[("coverage", "desc"), ("false_positives", "asc"), ("purity", "desc")],
)
