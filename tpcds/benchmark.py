import duckdb
import os
import time

DB_PATH = "/home/ruiying/ParallelAgents/tpcds/databases/base_sf1.duckdb"
SQLS_DIR = os.path.join(os.path.dirname(__file__), "sqls")
README_PATH = "/home/ruiying/ParallelAgents/tpcds/readme.md"

con = duckdb.connect(DB_PATH, read_only=True)

sql_files = sorted(f for f in os.listdir(SQLS_DIR) if f.endswith(".sql"))

results = []
for fname in sql_files:
    query_name = fname.replace(".sql", "")
    path = os.path.join(SQLS_DIR, fname)
    with open(path) as f:
        sql = f.read()
    try:
        start = time.perf_counter()
        con.execute(sql).fetchall()
        elapsed = time.perf_counter() - start
        status = f"{elapsed:.3f}s"
    except Exception as e:
        elapsed = None
        status = f"ERROR: {e}"
    print(f"{query_name}: {status}")
    results.append((query_name, status))

con.close()

# Sort by elapsed time (errors go last)
def sort_key(r):
    try:
        return float(r[1].rstrip("s"))
    except ValueError:
        return float("inf")

results.sort(key=sort_key)

# Build markdown table
table_lines = [
    "| Query | Time |",
    "|-------|------|",
]
for query_name, status in results:
    table_lines.append(f"| {query_name} | {status} |")

section = "## sf=1\n\n" + "\n".join(table_lines) + "\n"

# Upsert the ## sf=1 section in readme
if os.path.exists(README_PATH):
    with open(README_PATH) as f:
        content = f.read()
else:
    content = ""

HEADER = "## sf=1"
if HEADER in content:
    # Replace from this header to the next ## header (or end of file)
    start_idx = content.index(HEADER)
    next_header = content.find("\n## ", start_idx + 1)
    if next_header == -1:
        content = content[:start_idx] + section
    else:
        content = content[:start_idx] + section + "\n" + content[next_header + 1:]
else:
    content = content.rstrip("\n") + ("\n\n" if content else "") + section

os.makedirs(os.path.dirname(README_PATH), exist_ok=True)
with open(README_PATH, "w") as f:
    f.write(content)

print(f"\nResults written to {README_PATH}")
