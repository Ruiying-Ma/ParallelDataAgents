-- Template for fd_determinant.sql
-- Target attribute: ss_visit_segment
-- Replace <det1>, <det2>, ... (the full determinant set) and the FROM/JOIN
-- clause with your actual answer.
-- Output is a single row with two columns:
--   determinant_attrs : the list of determinant attributes
--   violating_groups  : number of groups that map to >1 distinct ss_visit_segment
--                       (must be 0 for the FD to hold)
SELECT
    '<det1>, <det2>, ...' AS determinant_attrs,   -- all determinant attributes
    COUNT(*)              AS violating_groups
FROM (
    SELECT <det1>, <det2>, ...                    -- all determinant attributes
    FROM <table_or_joins>
    GROUP BY <det1>, <det2>, ...                  -- all determinant attributes
    HAVING COUNT(DISTINCT ss_visit_segment) > 1
) violations;
