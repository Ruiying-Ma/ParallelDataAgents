import duckdb
con = duckdb.connect('db.duckdb', read_only=True, memory_limit='4GB', threads=4)
con.execute("""
SELECT quantile_cont(i_current_price, 0.5) AS item_price_median,
       COUNT(*) AS item_rows,
       MIN(i_current_price) AS min_price,
       MAX(i_current_price) AS max_price
FROM item
WHERE i_current_price IS NOT NULL
""")
