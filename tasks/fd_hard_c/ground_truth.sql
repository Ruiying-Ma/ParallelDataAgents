-- Ground truth (fd_hard_c): ss_visit_segment is an exact function of the 5-attribute
-- cross-table set {c_birth_country, d_day_name, i_size, hd_buy_potential, cd_credit_rating} (see run.py _inject_visit_segment;
-- mixed-radix digits lang(72), day(7), size(7), buy(5), credit(3) -> up to 52920 segments,
-- remapped to 1..N by a deterministic hash). Grouping by the RAW columns (NULL = its own
-- group) is at least as fine as the encoding, so violating_groups must be 0 and
-- max_segments_per_group must be 1.

WITH determinant AS (
    SELECT
        c.c_birth_country AS c_birth_country,
        d.d_day_name AS d_day_name,
        i.i_size AS i_size,
        hd.hd_buy_potential AS hd_buy_potential,
        cd.cd_credit_rating AS cd_credit_rating,
        ss.ss_visit_segment AS ss_visit_segment
    FROM store_sales ss
    LEFT JOIN customer c           ON ss.ss_customer_sk  = c.c_customer_sk
    LEFT JOIN date_dim d           ON ss.ss_sold_date_sk = d.d_date_sk
    LEFT JOIN item i               ON ss.ss_item_sk      = i.i_item_sk
    LEFT JOIN household_demographics hd ON ss.ss_hdemo_sk = hd.hd_demo_sk
    LEFT JOIN customer_demographics cd ON ss.ss_cdemo_sk = cd.cd_demo_sk
),
per_group AS (
    SELECT c_birth_country, d_day_name, i_size, hd_buy_potential, cd_credit_rating, COUNT(DISTINCT ss_visit_segment) AS n_segments
    FROM determinant
    GROUP BY c_birth_country, d_day_name, i_size, hd_buy_potential, cd_credit_rating
)
SELECT
    COUNT(*)                                  AS determinant_groups,
    SUM(CASE WHEN n_segments > 1 THEN 1 END)  AS violating_groups,      -- expect 0 (NULL = none)
    MAX(n_segments)                           AS max_segments_per_group -- expect 1
FROM per_group;
