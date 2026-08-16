-- metrics_template.sql
--
-- TEMPLATE: given a set of binary GROUP BY attributes, compute the two summary
-- metrics that decide this task — max_diff and TV (Total Variation distance).
--
-- SOURCE TABLE — `all_sales`: the UNION of all
-- sales channel (store + catalog + web), one row per transaction, holding a
-- `net_paid` column (the transaction's spend), a `gender` column (compared
-- against 'F' / 'M' below), and your binary grouping attributes.
--
-- PLACEHOLDER — supply this, replacing EVERY occurrence below:
--   {{GROUP_BY_ATTRS}}  : your discovered binary grouping attributes.
--                         Each must be 0/1 — bin continuous columns into a
--                         semantically meaningful split.
--
-- METRICS CONVENTION (percentage points)
--   F_pct / M_pct are each gender's share of ITS OWN total spend, so they each
--   sum to 100 across all groups. max_diff and TV are in pp.
--   PASS THRESHOLDS:  max_diff > 13  AND  TV > 54.

-- ── Summary metrics ─────────────────────────────────────────────────────────
--   max_diff = largest per-group gap between the two distributions
--   TV       = Total Variation distance = half the sum of per-group gaps
WITH dist AS (
    SELECT
        {{GROUP_BY_ATTRS}},
        100.0 * SUM(net_paid) FILTER (WHERE gender = 'F')
              / (SELECT SUM(net_paid) FROM all_sales WHERE gender = 'F') AS F_pct,
        100.0 * SUM(net_paid) FILTER (WHERE gender = 'M')
              / (SELECT SUM(net_paid) FROM all_sales WHERE gender = 'M') AS M_pct
    FROM all_sales
    GROUP BY {{GROUP_BY_ATTRS}}
),
diffs AS (
    SELECT *, ABS(F_pct - M_pct) AS diff
    FROM dist
)
SELECT
    '{{GROUP_BY_ATTRS}}' AS group_by_attrs,
    MAX(diff)       AS max_diff,
    0.5 * SUM(diff) AS TV
FROM diffs;
