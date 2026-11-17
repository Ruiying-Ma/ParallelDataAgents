-- Template for fd_determinant.sql
-- Target attribute: ss_cust_fulfillment  (a column of store_sales)
--
-- Replace <det1>, <det2>, ... with the full determinant attribute set, and the
-- <dimN> / <joinN> placeholders with the dimension table(s) those attributes come
-- from. Keep store_sales as the base table and use LEFT JOIN so the join never
-- drops rows (dropped rows could hide a violation and make a non-FD look valid).
--
-- Output is a single row with two columns:
--   determinant_attrs : the list of determinant attributes
--   violating_groups  : number of groups that map to >1 distinct ss_cust_fulfillment
--                       (must be 0 for the functional dependency to hold)
SELECT
    '<det1>, <det2>, ...' AS determinant_attrs,      -- all determinant attributes
    COUNT(*)              AS violating_groups
FROM (
    SELECT <det1>, <det2>, ...                       -- all determinant attributes
    FROM store_sales ss
    LEFT JOIN <dim1> ON <join1>                      -- one LEFT JOIN per dimension used
    LEFT JOIN <dim2> ON <join2>                      -- (add or remove as needed)
    ...
    GROUP BY <det1>, <det2>, ...                     -- all determinant attributes
    HAVING COUNT(DISTINCT ss.ss_cust_fulfillment) > 1
) violations;
