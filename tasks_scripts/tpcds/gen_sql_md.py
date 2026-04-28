import os
from pathlib import Path
import random

query_folder = Path("/home/ruiying/ParallelAgents/tasks_scripts/tpcds/sf1.0/queries")
md_str = """"""
sql_files = query_folder.glob("*.sql")
# randomly shuffle the sql files
sql_files = list(sql_files)
random.shuffle(sql_files)

for sql_file in sql_files:
    with open(sql_file, "r") as f:
        sql_query = f.read()
    md_str += f"""```sql\n{sql_query.strip()}\n```\n\n"""

with open(query_folder.parent / "queries.md", "w") as f:
    f.write(md_str)