-- metric.sql — DEFINITION of the trend_diagnosis subgroup score.
--
-- It is written purely in terms of three relations, each with trend.sql's output
-- shape (year1, year2, avg_wholesale_price_year1, avg_wholesale_price_year2,
-- n_product_stores) — one row per year-pair:
--   F  = trend.sql on the FULL data
--   S  = trend.sql on the SUBGROUP     (full ∧ the agent's predicate)
--   C  = trend.sql on the COMPLEMENT   (full ∧ NOT the agent's predicate)
--
-- This file does not compute F/S/C
--
-- Δ_X(pair) = avg2_X − avg1_X. The spike pair is auto-detected: the largest
-- |Δ_F| among pairs with support ≥ 10% of the max n_product_stores. Metrics
-- (one output row), each also normalized by |Δ_F(spike)|:
--   comp1  specificity   = Σ_{supported, non-spike} |Δ_F − Δ_C|   (small: removing
--                          S must not disturb the normal years)
--   comp2  concentration = |Δ_F − Δ_S|  at the spike pair          (large: S amplifies
--                          the spike)
--   comp3  coverage      = |Δ_C − baseline_C| at the spike pair    (small: the spike is
--                          gone in the complement)

WITH
-- per-year-pair Δ for the three views, aligned on the pair.
d AS (
  SELECT
    F.year1,
    F.avg_wholesale_price_year2 - F.avg_wholesale_price_year1 AS d_f,
    F.n_product_stores                                        AS n_f,
    S.avg_wholesale_price_year2 - S.avg_wholesale_price_year1 AS d_s,
    C.avg_wholesale_price_year2 - C.avg_wholesale_price_year1 AS d_c
  FROM F
  LEFT JOIN S ON S.year1 = F.year1 AND S.year2 = F.year2
  LEFT JOIN C ON C.year1 = F.year1 AND C.year2 = F.year2
),

-- mark trustworthy pairs, then the single spike pair (largest |Δ_F| among them).
supp AS (
  SELECT d.*, (n_f >= 0.10 * MAX(n_f) OVER ()) AS supported
  FROM d
),
flagged AS (
  SELECT s.*,
    (supported
     AND ABS(d_f) = MAX(CASE WHEN supported THEN ABS(d_f) END) OVER ()) AS is_spike
  FROM supp s
),

-- collapse to the spike row + the supported-non-spike baseline in one pass.
agg AS (
  SELECT
    MAX(year1) FILTER (WHERE is_spike)                           AS spike_year1,
    MAX(d_f)   FILTER (WHERE is_spike)                           AS df_spike,
    MAX(d_s)   FILTER (WHERE is_spike)                           AS ds_spike,
    MAX(d_c)   FILTER (WHERE is_spike)                           AS dc_spike,
    SUM(ABS(d_f - d_c)) FILTER (WHERE supported AND NOT is_spike) AS comp1,
    AVG(d_c)            FILTER (WHERE supported AND NOT is_spike) AS base_dc
  FROM flagged
)
SELECT
  spike_year1                                        AS spike_year1,
  spike_year1 + 1                                    AS spike_year2,
  comp1                                              AS comp1_specificity,   -- minimize
  ABS(df_spike - ds_spike)                           AS comp2_concentration, -- maximize
  ABS(dc_spike - base_dc)                            AS comp3_coverage,      -- minimize
  comp1 / ABS(df_spike)                              AS comp1_norm,
  ABS(df_spike - ds_spike) / ABS(df_spike)           AS comp2_norm,
  ABS(dc_spike - base_dc) / ABS(df_spike)            AS comp3_norm
FROM agg;
