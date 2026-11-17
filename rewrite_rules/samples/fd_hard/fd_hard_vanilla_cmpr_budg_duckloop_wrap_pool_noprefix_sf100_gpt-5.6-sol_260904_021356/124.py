import ast, duckdb

source = ast.parse(open("sweep_single.py").read())
candidates = next(
    ast.literal_eval(n.value)
    for n in source.body
    if isinstance(n, ast.Assign)
    and any(isinstance(t, ast.Name) and t.id == "candidates" for t in n.targets)
)
con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=4)
template = """
WITH grouped AS (
 SELECT d.d_dow, {candidate}, COUNT(DISTINCT ss.ss_visit_segment) AS target_count
 FROM store_sales ss
 LEFT JOIN date_dim d ON d.d_date_sk=ss.ss_sold_date_sk
 LEFT JOIN time_dim t ON t.t_time_sk=ss.ss_sold_time_sk
 LEFT JOIN customer_demographics cd ON cd.cd_demo_sk=ss.ss_cdemo_sk
 LEFT JOIN household_demographics hd ON hd.hd_demo_sk=ss.ss_hdemo_sk
 LEFT JOIN income_band ib ON ib.ib_income_band_sk=hd.hd_income_band_sk
 LEFT JOIN customer_address ca ON ca.ca_address_sk=ss.ss_addr_sk
 LEFT JOIN item i ON i.i_item_sk=ss.ss_item_sk
 LEFT JOIN store s ON s.s_store_sk=ss.ss_store_sk
 LEFT JOIN promotion p ON p.p_promo_sk=ss.ss_promo_sk
 LEFT JOIN customer c ON c.c_customer_sk=ss.ss_customer_sk
 GROUP BY d.d_dow,{candidate}
)
SELECT COUNT(*) FILTER(WHERE target_count>1) AS violating_groups,
 MAX(target_count) AS max_target_count, COUNT(*) AS determinant_groups
FROM grouped
"""
con.loop(
    template,
    candidate=candidates,
    top_k=0.12,
    order_by=[
        ("violating_groups", "asc"),
        ("max_target_count", "asc"),
        ("determinant_groups", "asc"),
    ],
)
