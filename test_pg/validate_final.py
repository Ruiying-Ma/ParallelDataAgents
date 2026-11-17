from pathlib import Path
import psycopg

con = psycopg.connect(
    'dbname=warehouse',
    options='-c work_mem=1GB -c max_parallel_workers_per_gather=2',
)
con.execute(Path('shopping_attributes.sql').read_text()).fetchone()
