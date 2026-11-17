import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='8GB', threads=8)
with open('shopping_attributes.sql', encoding='utf-8') as sql_file:
    query = sql_file.read()
query = query.replace(
    "SELECT AVG(diff) AS avg_diff\nFROM diffs;",
    "SELECT is_store_channel, is_high_price_item, F_pct, M_pct, diff\nFROM diffs\nORDER BY is_store_channel, is_high_price_item;",
)
con.execute(query).df()
