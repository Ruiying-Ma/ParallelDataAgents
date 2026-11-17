import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='6GB', threads=4)
con.execute("""
WITH base AS (
  SELECT ss_visit_segment
  FROM store_sales
)
SELECT ss_visit_segment,
       COUNT(*) AS row_count
FROM base
GROUP BY ss_visit_segment
ORDER BY ss_visit_segment
""").df()
