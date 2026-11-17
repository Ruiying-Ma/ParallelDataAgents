import ast
import duckdb

source = ast.parse(open("sweep_single.py").read())
candidates = next(
    ast.literal_eval(node.value)
    for node in source.body
    if isinstance(node, ast.Assign)
    and any(isinstance(t, ast.Name) and t.id == "candidates" for t in node.targets)
)
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)
joins = {
    "ss": "",
    "d": "JOIN date_dim d ON d.d_date_sk=ss.ss_sold_date_sk",
    "t": "JOIN time_dim t ON t.t_time_sk=ss.ss_sold_time_sk",
    "cd": "JOIN customer_demographics cd ON cd.cd_demo_sk=ss.ss_cdemo_sk",
    "hd": "JOIN household_demographics hd ON hd.hd_demo_sk=ss.ss_hdemo_sk",
    "ib": "JOIN household_demographics hd ON hd.hd_demo_sk=ss.ss_hdemo_sk JOIN income_band ib ON ib.ib_income_band_sk=hd.hd_income_band_sk",
    "ca": "JOIN customer_address ca ON ca.ca_address_sk=ss.ss_addr_sk",
    "i": "JOIN item i ON i.i_item_sk=ss.ss_item_sk",
    "s": "JOIN store s ON s.s_store_sk=ss.ss_store_sk",
    "p": "JOIN promotion p ON p.p_promo_sk=ss.ss_promo_sk",
    "c": "JOIN customer c ON c.c_customer_sk=ss.ss_customer_sk",
}
queries = []
for expression in candidates:
    alias = expression.split(".")[0]
    queries.append(
        f"SELECT ss.ss_visit_segment, COUNT(DISTINCT struct_pack(v := {expression})) AS value_count FROM store_sales ss {joins[alias]} GROUP BY ss.ss_visit_segment"
    )
template = """
WITH grouped AS ({query})
SELECT COUNT(*) FILTER (WHERE value_count > 1) AS violating_segments,
       MAX(value_count) AS max_values_per_segment,
       COUNT(*) AS segment_count
FROM grouped
"""
con.loop(
    template,
    query=queries,
    top_k=0.15,
    order_by=[
        ("violating_segments", "asc"),
        ("max_values_per_segment", "asc"),
        ("segment_count", "desc"),
    ],
)
