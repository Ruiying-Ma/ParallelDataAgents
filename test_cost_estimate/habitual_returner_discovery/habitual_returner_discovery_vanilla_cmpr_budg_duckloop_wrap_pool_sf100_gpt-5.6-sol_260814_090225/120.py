import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='20GB', threads=6)
with open('pattern.sql') as sql_file:
    con.execute(sql_file.read())
