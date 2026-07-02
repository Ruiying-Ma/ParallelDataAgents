-- Ground truth: functional dependency for the synthetic `ss_visit_segment`
-- column injected into store_sales by run.py (_inject_visit_segment).
--
-- The determinant is the following 3-attribute cross-table set:
--     customer.c_birth_country
--     date_dim.d_day_name
--     item.i_size
--
-- i.e.  {c_birth_country, d_day_name, i_size} --> ss_visit_segment
--       (an exact FD, zero violations)
--
-- run.py builds ss_visit_segment as a deterministic function of these three
-- attributes: c_birth_country is bucketed into 72 groups by primary official
-- language (see _COUNTRY_LANG / _LANG_SPLITS), then combined with d_day_name and
-- i_size via a positional encoding
--     language_bucket (0-71) * 49 + day_bucket (0-6) * 7 + size_bucket (0-6),
-- and the sparse formula values are remapped to contiguous 1..N categories.
-- NULL foreign keys / NULL country are bucketed via the same COALESCE defaults
-- used at injection time, so every determinant group maps to exactly one segment
-- regardless of LEFT vs INNER join.
--
-- The query below VERIFIES the FD at the raw-column level: c_birth_country
-- determines its language bucket, so grouping by the raw columns is at least as
-- fine as grouping by the encoding. For an exact FD every group has exactly one
-- distinct segment, so `violating_groups` must be 0 and `max_segments_per_group`
-- must be 1.

WITH determinant AS (
    SELECT
        c.c_birth_country                    AS c_birth_country,
        COALESCE(d.d_day_name, 'Monday')     AS d_day_name,
        COALESCE(i.i_size,     'N/A')        AS i_size,
        ss.ss_visit_segment                  AS ss_visit_segment
    FROM store_sales ss
    LEFT JOIN date_dim d  ON ss.ss_sold_date_sk = d.d_date_sk
    LEFT JOIN item i      ON ss.ss_item_sk      = i.i_item_sk
    LEFT JOIN customer c  ON ss.ss_customer_sk  = c.c_customer_sk
),
per_group AS (
    SELECT
        c_birth_country, d_day_name, i_size,
        COUNT(DISTINCT ss_visit_segment) AS n_segments
    FROM determinant
    GROUP BY c_birth_country, d_day_name, i_size
)
SELECT
    COUNT(*)                                  AS determinant_groups,
    SUM(CASE WHEN n_segments > 1 THEN 1 END)  AS violating_groups,      -- expect 0
    MAX(n_segments)                           AS max_segments_per_group -- expect 1
FROM per_group;
