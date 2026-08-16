"""
Explore multi-block (CTE + outer query) optimization in DuckDB.

Question: does DuckDB FOLD (inline) a non-recursive CTE into the outer query
so the whole thing becomes one fused set of pipelines (good for pipeline
parallelism), or does it MATERIALIZE the CTE as a separate blocking operator
that breaks the pipeline?

We run the same logical query three ways and dump the PHYSICAL plan tree:
  1. CTE referenced ONCE            -> DuckDB inlines by default
  2. CTE referenced TWICE           -> DuckDB tends to materialize (share scan)
  3. CTE with explicit MATERIALIZED -> forced materialization even if used once
"""

import duckdb

con = duckdb.connect("tpcds/databases/base_sf1.duckdb", read_only=True)
con.execute("PRAGMA threads=4")

# ---- CTE aggregates store_sales x date_dim; outer joins the result to item ----
Q_ONCE = """
WITH monthly_item_sales AS (
    SELECT ss.ss_item_sk        AS item_sk,
           d.d_moy              AS month,
           SUM(ss.ss_net_paid)  AS net_paid,
           COUNT(*)             AS n
    FROM store_sales ss
    JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
    WHERE d.d_year = 2001
    GROUP BY ss.ss_item_sk, d.d_moy
)
SELECT i.i_category,
       m.month,
       SUM(m.net_paid) AS category_net_paid,
       SUM(m.n)        AS category_rows
FROM monthly_item_sales m
JOIN item i ON m.item_sk = i.i_item_sk
GROUP BY i.i_category, m.month
ORDER BY category_net_paid DESC
LIMIT 20;
"""

# Same CTE, but referenced twice (self-join month vs month+1) -> share candidate
Q_TWICE = """
WITH monthly_item_sales AS (
    SELECT ss.ss_item_sk        AS item_sk,
           d.d_moy              AS month,
           SUM(ss.ss_net_paid)  AS net_paid
    FROM store_sales ss
    JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
    WHERE d.d_year = 2001
    GROUP BY ss.ss_item_sk, d.d_moy
)
SELECT cur.item_sk,
       cur.month,
       cur.net_paid,
       prev.net_paid AS prev_month_net_paid
FROM monthly_item_sales cur
JOIN monthly_item_sales prev
  ON cur.item_sk = prev.item_sk
 AND cur.month   = prev.month + 1
ORDER BY cur.net_paid DESC
LIMIT 20;
"""

# Force materialization with the MATERIALIZED hint, single reference
Q_MAT = Q_ONCE.replace(
    "WITH monthly_item_sales AS (",
    "WITH monthly_item_sales AS MATERIALIZED (",
)


def dump(title, sql):
    print("=" * 78)
    print(title)
    print("=" * 78)
    plan = con.execute("EXPLAIN " + sql).fetchall()
    for _phase, text in plan:
        print(text)
    print()


dump("1) CTE referenced ONCE  (default -> expect INLINED/folded)", Q_ONCE)
dump("2) CTE referenced TWICE (default -> expect MATERIALIZED/shared)", Q_TWICE)
dump("3) CTE MATERIALIZED hint, single ref (forced materialization)", Q_MAT)
