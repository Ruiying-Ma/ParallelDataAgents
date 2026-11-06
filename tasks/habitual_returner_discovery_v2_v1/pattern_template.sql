-- Template: coverage & purity of a pattern
--
--   coverage = matched habitual returners / all habitual returners   (recall)
--   purity   = matched habitual returners / all matched customers     (precision)
--
-- A valid pattern reaches coverage >= 0.99 AND purity = 1.0.

WITH matched AS (
    -- Your pattern: the customers whose history contains the chain.
    -- SELECT DISTINCT the customer, and link each consecutive pair of activity
    -- tables by EXACTLY two predicates:
    --   * one equivalence key   e1.<key> = e2.<key>
    --   * strict date order     e1.<earlier_date> < e2.<later_date>
    -- and on EXACTLY ONE consecutive pair, also the 10-day window:
    --   * e2.<later_date> - e1.<earlier_date> <= 10
    SELECT DISTINCT e1.<customer_col> AS customer_sk
    FROM <activity_table_1> e1
    JOIN <activity_table_2> e2
      ON e1.<join_key>     = e2.<join_key>
     AND e1.<earlier_date> < e2.<later_date>
     AND e2.<later_date> - e1.<earlier_date> <= 10   -- on exactly ONE pair of the chain
    ...
)
SELECT
    count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE
        / (SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner = 1)
        AS coverage,
    avg(l.habitual_returner)::DOUBLE
        AS purity
FROM matched m
JOIN habitual_returner_labels l USING (customer_sk)
