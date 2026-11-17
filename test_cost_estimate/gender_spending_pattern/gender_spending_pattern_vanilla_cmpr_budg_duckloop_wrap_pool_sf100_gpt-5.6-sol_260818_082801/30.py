import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='8GB', threads=8)
with open('shopping_attributes.sql', encoding='utf-8') as sql_file:
    con.execute(sql_file.read()).df()
