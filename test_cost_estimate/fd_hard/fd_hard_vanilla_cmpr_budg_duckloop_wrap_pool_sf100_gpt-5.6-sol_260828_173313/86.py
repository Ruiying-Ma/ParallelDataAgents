import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='8GB', threads=4)
con.execute("""
WITH grouped AS (
    SELECT
        GROUPING_ID(i.i_size, d.d_dow, c.c_birth_country) AS grouping_id,
        COUNT(DISTINCT ss.ss_visit_segment) AS target_count
    FROM store_sales ss
    JOIN item i ON i.i_item_sk = ss.ss_item_sk
    JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
    GROUP BY GROUPING SETS (
        (i.i_size, d.d_dow),
        (i.i_size, c.c_birth_country),
        (d.d_dow, c.c_birth_country)
    )
)
SELECT
    CASE grouping_id
        WHEN 1 THEN 'i_size, d_dow'
        WHEN 2 THEN 'i_size, c_birth_country'
        WHEN 4 THEN 'd_dow, c_birth_country'
    END AS determinant_subset,
    COUNT(*) FILTER (WHERE target_count > 1) AS violating_groups
FROM grouped
GROUP BY grouping_id
ORDER BY grouping_id
""").df()
