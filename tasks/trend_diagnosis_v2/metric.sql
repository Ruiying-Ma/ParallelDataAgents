-- Score a candidate subgroup, given three relations with trend.sql's output shape:
--   F = the trend computed over the full cross_sales
--   S = the trend computed over the subgroup (cross_sales ∧ predicate)
--   C = the trend computed over the complement  (cross_sales ∧ NOT predicate)
-- Δ = avg_wholesale_price_year2 − year1; spike pair = largest Δ_F (biggest
-- INCREASE) with n_product_stores ≥ 10% of the max; baseline = mean Δ_F over the
-- other supported pairs. (Signed max, not |Δ_F|: the injected anomaly is a price
-- jump, so a negative sampling noise-dip must never be mistaken for the spike.)
-- PASS: explanatory_power ≥ 0.75 (removing S clears the spike) AND
--       concentration ≥ 2.2 (S alone shows the spike far more strongly than F).
WITH d AS (
  SELECT F.year1,
         F.avg_wholesale_price_year2 - F.avg_wholesale_price_year1 AS d_f,
         F.n_product_stores                                        AS n_f,
         S.avg_wholesale_price_year2 - S.avg_wholesale_price_year1 AS d_s,
         C.avg_wholesale_price_year2 - C.avg_wholesale_price_year1 AS d_c
  FROM F
  LEFT JOIN S ON S.year1 = F.year1 AND S.year2 = F.year2
  LEFT JOIN C ON C.year1 = F.year1 AND C.year2 = F.year2
),
sup AS (SELECT *, n_f >= 0.10 * MAX(n_f) OVER () AS supported FROM d),
spk AS (SELECT *, supported AND d_f = MAX(CASE WHEN supported THEN d_f END) OVER () AS is_spike FROM sup),
agg AS (
  SELECT MAX(d_f) FILTER (WHERE is_spike)                   AS df,
         MAX(d_s) FILTER (WHERE is_spike)                   AS ds,
         MAX(d_c) FILTER (WHERE is_spike)                   AS dc,
         AVG(d_f) FILTER (WHERE supported AND NOT is_spike) AS base
  FROM spk
)
SELECT (df - dc) / (df - base) AS explanatory_power,
       (ds - base) / (df - base) AS concentration
FROM agg;
