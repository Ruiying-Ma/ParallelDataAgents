SELECT table_name, estimated_size AS num_rows
FROM duckdb_tables()
ORDER BY num_rows DESC;