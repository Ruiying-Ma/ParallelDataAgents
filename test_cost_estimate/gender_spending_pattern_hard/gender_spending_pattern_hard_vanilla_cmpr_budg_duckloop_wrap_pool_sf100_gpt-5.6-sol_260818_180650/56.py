import ast
from pathlib import Path
import duckdb

module = ast.parse(Path("sweep_numeric.py").read_text())
prefix = next(ast.literal_eval(node.value) for node in module.body
              if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
              and node.targets[0].id == "prefix")
prefix = prefix.split("), stats AS (")[0] + ")\n"

channels = {
    "store_vs_remote": "CASE WHEN sales_channel = 'store' THEN 1 ELSE 0 END",
    "web_vs_other": "CASE WHEN sales_channel = 'web' THEN 1 ELSE 0 END",
    "catalog_vs_other": "CASE WHEN sales_channel = 'catalog' THEN 1 ELSE 0 END",
}
combos = []
for q_int in range(5, 100, 5):
    q = q_int / 100
    for dow_cut in range(1, 7):
        for channel_name, channel_expr in channels.items():
            combos.append(
                "CASE WHEN i_current_price >= "
                f"(SELECT quantile_cont(i_current_price, {q}) FROM all_sales) THEN 1 ELSE 0 END AS attr1, "
                f"CASE WHEN d_dow >= {dow_cut} THEN 1 ELSE 0 END AS attr2, "
                f"{channel_expr} AS attr3 /* price_q{q_int} + dow_ge_{dow_cut} + {channel_name} */"
            )

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)
con.loop(
    r"""
    WITH grouped AS (
        SELECT {combo}, gender, SUM(net_paid) AS spend
        FROM all_sales
        WHERE gender IN ('F', 'M')
        GROUP BY attr1, attr2, attr3, gender
    ), totals AS (
        SELECT gender, SUM(spend) AS total_spend FROM grouped GROUP BY gender
    ), cells AS (
        SELECT attr1, attr2, attr3,
            100.0 * COALESCE(MAX(spend) FILTER (WHERE gender = 'F'), 0)
                / MAX(total_spend) FILTER (WHERE gender = 'F') AS f_pct,
            100.0 * COALESCE(MAX(spend) FILTER (WHERE gender = 'M'), 0)
                / MAX(total_spend) FILTER (WHERE gender = 'M') AS m_pct
        FROM grouped JOIN totals USING (gender)
        GROUP BY attr1, attr2, attr3
    )
    SELECT CASE WHEN COUNT(*) = 8 THEN AVG(ABS(f_pct - m_pct)) ELSE -1 END AS avg_diff,
        COUNT(*) AS n_groups
    FROM cells
    """,
    prefix=prefix, combo=combos, top_k=0.03,
    order_by=[("avg_diff", "desc"), ("n_groups", "desc")],
)
