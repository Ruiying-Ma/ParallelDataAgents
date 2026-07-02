-- Ground truth: functional dependency for the synthetic `ss_visit_segment`
-- column injected into store_sales by run.py (_inject_visit_segment).
--
-- The determinant is the following 5-attribute cross-table set:
--     date_dim.d_day_name
--     time_dim.t_shift
--     customer_demographics.cd_credit_rating
--     household_demographics.hd_buy_potential
--     item.i_size
--
-- i.e.  {d_day_name, t_shift, cd_credit_rating, hd_buy_potential, i_size}
--       --> ss_visit_segment   (an exact FD, zero violations)
--
-- run.py builds ss_visit_segment as a deterministic function of these five
-- attributes (each encoded as an 8-ary digit), then remaps the sparse formula
-- values to contiguous 1..N categories. NULL foreign keys are bucketed via the
-- same COALESCE defaults used at injection time, so every determinant group maps
-- to exactly one segment regardless of LEFT vs INNER join.
--
-- The query below VERIFIES the FD: it groups store_sales by the determinant
-- (replicating the COALESCE defaults from run.py) and reports, for each group,
-- how many distinct ss_visit_segment values occur. For an exact FD every group
-- has exactly one distinct value, so `violating_groups` must be 0 and
-- `max_segments_per_group` must be 1.

WITH determinant AS (
    SELECT
        COALESCE(d.d_day_name,        'Monday')  AS d_day_name,
        COALESCE(t.t_shift,           'first')   AS t_shift,
        COALESCE(cd.cd_credit_rating, 'Unknown') AS cd_credit_rating,
        COALESCE(hd.hd_buy_potential, 'Unknown') AS hd_buy_potential,
        COALESCE(i.i_size,            'N/A')     AS i_size,
        ss.ss_visit_segment                      AS ss_visit_segment
    FROM store_sales ss
    LEFT JOIN date_dim d                ON ss.ss_sold_date_sk = d.d_date_sk
    LEFT JOIN time_dim t                ON ss.ss_sold_time_sk = t.t_time_sk
    LEFT JOIN customer_demographics cd  ON ss.ss_cdemo_sk     = cd.cd_demo_sk
    LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk     = hd.hd_demo_sk
    LEFT JOIN item i                    ON ss.ss_item_sk      = i.i_item_sk
),
per_group AS (
    SELECT
        d_day_name, t_shift, cd_credit_rating, hd_buy_potential, i_size,
        COUNT(DISTINCT ss_visit_segment) AS n_segments
    FROM determinant
    GROUP BY d_day_name, t_shift, cd_credit_rating, hd_buy_potential, i_size
)
SELECT
    COUNT(*)                                  AS determinant_groups,
    SUM(CASE WHEN n_segments > 1 THEN 1 END)  AS violating_groups,      -- expect 0
    MAX(n_segments)                           AS max_segments_per_group -- expect 1
FROM per_group;
