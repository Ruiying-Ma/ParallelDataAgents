import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)
con.execute(
    """
    SELECT
      COUNT(*) AS rows,
      COUNT(ss_visit_segment) AS nonnull_targets,
      COUNT(DISTINCT ss_visit_segment) AS target_values,
      MIN(ss_visit_segment) AS min_target,
      MAX(ss_visit_segment) AS max_target,
      approx_count_distinct(ss_ticket_number) AS approx_tickets
    FROM store_sales
    """
)
