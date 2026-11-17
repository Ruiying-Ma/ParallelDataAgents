import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='8GB', threads=4)
con.execute("""
SELECT COUNT(*) AS violating_groups
FROM (
    SELECT i.i_size, d.d_dow, c.c_birth_country
    FROM store_sales ss
    LEFT JOIN item i ON i.i_item_sk = ss.ss_item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    LEFT JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
    GROUP BY i.i_size, d.d_dow, c.c_birth_country
    HAVING COUNT(DISTINCT ss.ss_visit_segment) > 1
) violations
""").df()
