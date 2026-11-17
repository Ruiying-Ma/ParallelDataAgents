-- Ground truth: proves the functional dependency for the synthetic
-- `ss_cust_fulfillment` column injected by run.py (_inject_cust_fulfillment).
--
-- This is the fd_determinant_template.sql filled in with the intended answer:
--     store.s_number_employees        (service supply / staffing)
--     date_dim.d_dow                  (day-of-week crowding / demand)
--     customer.c_preferred_cust_flag  (loyalty tier)
--
--     {s_number_employees, d_dow, c_preferred_cust_flag} --> ss_cust_fulfillment
--
-- It VERIFIES ONLY that the 3-set determines the target (an exact FD): grouping by
-- the three raw columns, no group maps to more than one distinct ss_cust_fulfillment,
-- so violating_groups = 0.  MINIMALITY (that no 1- or 2-attribute subset also
-- determines the target) is checked separately by check_minimality.py.
--
-- run.py CLEANED store_sales (per-ticket NULL FKs back-filled) and NULL-filled the
-- determinant value columns, so the join keys and the three determinant values are
-- all non-NULL. LEFT JOINs are used so the join never drops a row.

SELECT
    's_number_employees, d_dow, c_preferred_cust_flag' AS determinant_attrs,
    COUNT(*)                                           AS violating_groups   -- expect 0
FROM (
    SELECT s.s_number_employees, d.d_dow, c.c_preferred_cust_flag
    FROM store_sales ss
    LEFT JOIN store    s ON ss.ss_store_sk     = s.s_store_sk
    LEFT JOIN date_dim d ON ss.ss_sold_date_sk = d.d_date_sk
    LEFT JOIN customer c ON ss.ss_customer_sk  = c.c_customer_sk
    GROUP BY s.s_number_employees, d.d_dow, c.c_preferred_cust_flag
    HAVING COUNT(DISTINCT ss.ss_cust_fulfillment) > 1
) violations;
