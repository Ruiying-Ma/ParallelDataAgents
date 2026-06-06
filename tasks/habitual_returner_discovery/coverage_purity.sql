-- Template: coverage & purity of a candidate pattern
--
-- This is how a candidate pattern is scored against the ground truth. Plug your
-- candidate in as the `matched` CTE: it must return the customers the pattern
-- predicts as habitual returners — one row per customer, with a `customer_sk`
-- column (use DISTINCT so no customer is counted twice). Coverage and purity are
-- then measured against the injected `habitual_returner_labels` table
-- (columns: customer_sk, habitual_returner).
--
--   coverage = matched habitual returners / all habitual returners   (recall)
--   purity   = matched habitual returners / all matched customers     (precision)
--
-- A valid pattern reaches coverage = 1.0 AND purity = 1.0.

WITH matched AS (
    -- {{ candidate pattern: SELECT DISTINCT customer_sk FROM <chain join> }}
)
SELECT
    count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE
        / (SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner = 1)
        AS coverage,
    avg(l.habitual_returner)::DOUBLE
        AS purity
FROM matched m
JOIN habitual_returner_labels l USING (customer_sk)
