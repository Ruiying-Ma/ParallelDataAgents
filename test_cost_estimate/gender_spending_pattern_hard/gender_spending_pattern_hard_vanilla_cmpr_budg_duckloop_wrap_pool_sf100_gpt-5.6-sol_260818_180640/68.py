import duckdb
con = duckdb.connect('db.duckdb', read_only=True, memory_limit='8GB', threads=8)
with open('shopping_attributes.sql', 'r', encoding='utf-8') as handle:
    con.execute(handle.read())
