from pathlib import Path
import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)
con.execute(Path("shopping_attributes.sql").read_text()).df()
