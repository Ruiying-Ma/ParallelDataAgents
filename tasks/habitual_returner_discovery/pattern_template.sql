-- Template: coverage & purity of a pattern
--
--   coverage = matched habitual returners / all habitual returners   (recall)
--   purity   = matched habitual returners / all matched customers     (precision)
--
-- A valid pattern reaches coverage = 1.0 AND purity = 1.0.

WITH matched AS (
    -- {{ your pattern: SELECT DISTINCT customer_sk FROM <chain join> }}
)
SELECT
    count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE
        / (SELECT count(*) FROM habitual_returner_labels WHERE habitual_returner = 1)
        AS coverage,
    avg(l.habitual_returner)::DOUBLE
        AS purity
FROM matched m
JOIN habitual_returner_labels l USING (customer_sk)
