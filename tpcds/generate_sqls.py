import duckdb
import os

output_dir = os.path.join(os.path.dirname(__file__), "sqls")
os.makedirs(output_dir, exist_ok=True)

con = duckdb.connect()
con.execute("LOAD tpcds")

rows = con.execute("SELECT query_nr, query FROM tpcds_queries()").fetchall()

for query_nr, query in rows:
    path = os.path.join(output_dir, f"q{query_nr:02d}.sql")
    with open(path, "w") as f:
        f.write(query.strip() + "\n")
    print(f"Wrote {path}")

print(f"\nTotal: {len(rows)} queries")
