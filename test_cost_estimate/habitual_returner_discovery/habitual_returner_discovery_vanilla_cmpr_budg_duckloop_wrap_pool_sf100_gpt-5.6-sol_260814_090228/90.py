import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=4)
with open("pattern.sql") as handle:
    con.execute(handle.read()).df()
