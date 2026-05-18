-- similarity.sql
-- Computes the temporal-gap similarity between item {X} and item {Y}.
--
-- Used to identify complementary product pairs: items that customers
-- consistently purchase close together in time, signalling co-purchase
-- demand suitable for bundling, shelf placement, or recommendations.
--
-- The similarity is the mean of four factors, all in [0, 1]:
--
--   similarity = (coverage + proximity + occasion_rate + channel_consistency) / 4
--
--   coverage             — Jaccard similarity of the two items' distinct buyer
--                          sets: n_shared / (n_X + n_Y − n_shared).  Rewards
--                          broad co-purchase overlap; penalises pairs that share
--                          only a handful of customers relative to their full
--                          buyer bases.
--
--   proximity            — 1 / (1 + mean_min_gap_days).  For each shared
--                          customer we cross-join their X-events with their
--                          Y-events, take the nearest-neighbour gap (in days)
--                          for each event, and average over all events of both
--                          items.  Approaches 1 when purchases cluster on the
--                          same days.
--
--   occasion_rate        — Fraction of shared customers whose nearest X–Y gap
--                          is 0 days (i.e., they bought both items on the same
--                          day at least once).  Rewards pairs that are routinely
--                          bought on the same shopping trip.
--
--   channel_consistency  — Fraction of (X-event, Y-event) cross-pairs (within
--                          shared customers) that use the same retail channel
--                          (store / catalog / web).  Rewards items that tend
--                          to be purchased together in the same shopping
--                          context rather than across different channels.
--
-- If no customer purchased both items, n_shared_customers = 0 and
-- all columns (mean_min_gap_days, coverage, proximity, occasion_rate,
-- channel_consistency, similarity) are 0.
--
-- Parameters
--   {X}  i_item_sk of one item in the pair
--   {Y}  i_item_sk of the other item in the pair

WITH x_events AS (
    SELECT ss_customer_sk  AS customer_sk,
           ss_sold_date_sk AS date_sk,
           'store'         AS channel
    FROM store_sales
    WHERE ss_item_sk        = {X}
      AND ss_customer_sk  IS NOT NULL
      AND ss_sold_date_sk IS NOT NULL
    UNION ALL
    SELECT cs_bill_customer_sk,
           cs_sold_date_sk,
           'catalog'
    FROM catalog_sales
    WHERE cs_item_sk            = {X}
      AND cs_bill_customer_sk IS NOT NULL
      AND cs_sold_date_sk     IS NOT NULL
    UNION ALL
    SELECT ws_bill_customer_sk,
           ws_sold_date_sk,
           'web'
    FROM web_sales
    WHERE ws_item_sk            = {X}
      AND ws_bill_customer_sk IS NOT NULL
      AND ws_sold_date_sk     IS NOT NULL
),
y_events AS (
    SELECT ss_customer_sk  AS customer_sk,
           ss_sold_date_sk AS date_sk,
           'store'         AS channel
    FROM store_sales
    WHERE ss_item_sk        = {Y}
      AND ss_customer_sk  IS NOT NULL
      AND ss_sold_date_sk IS NOT NULL
    UNION ALL
    SELECT cs_bill_customer_sk,
           cs_sold_date_sk,
           'catalog'
    FROM catalog_sales
    WHERE cs_item_sk            = {Y}
      AND cs_bill_customer_sk IS NOT NULL
      AND cs_sold_date_sk     IS NOT NULL
    UNION ALL
    SELECT ws_bill_customer_sk,
           ws_sold_date_sk,
           'web'
    FROM web_sales
    WHERE ws_item_sk            = {Y}
      AND ws_bill_customer_sk IS NOT NULL
      AND ws_sold_date_sk     IS NOT NULL
),
cross_gaps AS (
    SELECT
        xe.customer_sk,
        xe.date_sk                   AS x_date_sk,
        xe.channel                   AS x_channel,
        ye.date_sk                   AS y_date_sk,
        ye.channel                   AS y_channel,
        ABS(xe.date_sk - ye.date_sk) AS gap_days
    FROM x_events xe
    JOIN y_events ye ON xe.customer_sk = ye.customer_sk
),
per_x_min AS (
    -- For each (customer, X-event): days to nearest Y-event
    SELECT customer_sk, x_date_sk, MIN(gap_days) AS min_gap
    FROM cross_gaps
    GROUP BY customer_sk, x_date_sk
),
per_y_min AS (
    -- For each (customer, Y-event): days to nearest X-event
    SELECT customer_sk, y_date_sk, MIN(gap_days) AS min_gap
    FROM cross_gaps
    GROUP BY customer_sk, y_date_sk
),
all_per_event_mins AS (
    SELECT min_gap FROM per_x_min
    UNION ALL
    SELECT min_gap FROM per_y_min
),
per_customer_min AS (
    -- For each shared customer: their closest X–Y gap across all event pairs
    SELECT customer_sk, MIN(gap_days) AS min_gap
    FROM cross_gaps
    GROUP BY customer_sk
),
n_x_buyers AS (SELECT COUNT(DISTINCT customer_sk) AS n FROM x_events),
n_y_buyers AS (SELECT COUNT(DISTINCT customer_sk) AS n FROM y_events),
n_shared   AS (SELECT COUNT(DISTINCT customer_sk) AS n FROM cross_gaps)
SELECT
    {X}                                                                    AS item_x,
    {Y}                                                                    AS item_y,
    (SELECT n FROM n_shared)                                               AS n_shared_customers,
    COALESCE(AVG(min_gap), 0.0)                                            AS mean_min_gap_days,
    -- Factor 1: coverage — Jaccard of distinct buyer sets
    (SELECT n FROM n_shared) * 1.0
        / NULLIF(
            (SELECT n FROM n_x_buyers)
          + (SELECT n FROM n_y_buyers)
          - (SELECT n FROM n_shared),
            0)                                                             AS coverage,
    -- Factor 2: proximity
    CASE WHEN COUNT(*) = 0 THEN 0.0
         ELSE 1.0 / (1.0 + AVG(min_gap))
    END                                                                    AS proximity,
    -- Factor 3: occasion_rate — fraction of shared customers with a same-day purchase
    COALESCE(
        (SELECT COUNT(*) FILTER (WHERE min_gap = 0) * 1.0
                / NULLIF(COUNT(*), 0)
         FROM per_customer_min),
        0.0)                                                               AS occasion_rate,
    -- Factor 4: channel consistency
    COALESCE(
        (SELECT COUNT(*) FILTER (WHERE x_channel = y_channel) * 1.0
                / NULLIF(COUNT(*), 0)
         FROM cross_gaps),
        0.0)                                                               AS channel_consistency,
    -- Composite: mean of all four factors; 0 when no shared customers
    CASE
        WHEN COUNT(*) = 0 THEN 0.0
        ELSE (
              (SELECT n FROM n_shared) * 1.0
                  / NULLIF(
                      (SELECT n FROM n_x_buyers)
                    + (SELECT n FROM n_y_buyers)
                    - (SELECT n FROM n_shared),
                      0)
            + 1.0 / (1.0 + AVG(min_gap))
            + (SELECT COUNT(*) FILTER (WHERE min_gap = 0) * 1.0
                      / NULLIF(COUNT(*), 0)
               FROM per_customer_min)
            + (SELECT COUNT(*) FILTER (WHERE x_channel = y_channel) * 1.0
                      / NULLIF(COUNT(*), 0)
               FROM cross_gaps)
        ) / 4.0
    END                                                                    AS similarity
FROM all_per_event_mins;
