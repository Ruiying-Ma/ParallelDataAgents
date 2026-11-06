-- metric.sql — table-similarity score
--
-- Compares the agent's reconstructed table `recovered_view` against the given
-- ground-truth `sales_profile`. Before running this metric, both tables MUST
-- have the same column names:
--     id, avg_qty, avg_list_price, avg_coupon, avg_sales_price
--
--   * tuple alignment  : value-join on `id` (sales_profile.id = recovered_view.id);
--                        `id` is the join key only, never scored.
--   * per-cell score   : null-aware, simplified numeric similarity
--                          both NULL        -> 1
--                          exactly one NULL -> 0
--                          else             -> 1 - min(1, |a-b| / max(|a|,|b|,1))
--   * aggregate        : cell-level F1 over the four value columns
--                          M               = sum of matched per-cell similarities
--                          recovered_cells = 4 * (#recovered_view rows)
--                          truth_cells     = 4 * (#sales_profile rows)
--                          f1_score        = 2*M / (recovered_cells + truth_cells)
--                        (= 2PR/(P+R) with P=M/recovered_cells, R=M/truth_cells;
--                         rows present on only one side lower precision/recall.)
--
-- f1_score is in [0,1]; 1.0 == exact reproduction.

WITH sim AS (   -- sp = sales_profile (ground truth), rv = recovered_view (agent output)
    SELECT
          (CASE WHEN sp.avg_qty IS NULL AND rv.avg_qty IS NULL THEN 1.0
                WHEN sp.avg_qty IS NULL OR  rv.avg_qty IS NULL THEN 0.0
                ELSE 1 - LEAST(1, abs(rv.avg_qty - sp.avg_qty)
                              / GREATEST(abs(rv.avg_qty), abs(sp.avg_qty), 1)) END)
        + (CASE WHEN sp.avg_list_price IS NULL AND rv.avg_list_price IS NULL THEN 1.0
                WHEN sp.avg_list_price IS NULL OR  rv.avg_list_price IS NULL THEN 0.0
                ELSE 1 - LEAST(1, abs(rv.avg_list_price - sp.avg_list_price)
                              / GREATEST(abs(rv.avg_list_price), abs(sp.avg_list_price), 1)) END)
        + (CASE WHEN sp.avg_coupon IS NULL AND rv.avg_coupon IS NULL THEN 1.0
                WHEN sp.avg_coupon IS NULL OR  rv.avg_coupon IS NULL THEN 0.0
                ELSE 1 - LEAST(1, abs(rv.avg_coupon - sp.avg_coupon)
                              / GREATEST(abs(rv.avg_coupon), abs(sp.avg_coupon), 1)) END)
        + (CASE WHEN sp.avg_sales_price IS NULL AND rv.avg_sales_price IS NULL THEN 1.0
                WHEN sp.avg_sales_price IS NULL OR  rv.avg_sales_price IS NULL THEN 0.0
                ELSE 1 - LEAST(1, abs(rv.avg_sales_price - sp.avg_sales_price)
                              / GREATEST(abs(rv.avg_sales_price), abs(sp.avg_sales_price), 1)) END)
        AS row_sim
    FROM sales_profile sp JOIN recovered_view rv ON sp.id = rv.id
),
agg AS (
    SELECT
        COALESCE((SELECT sum(row_sim) FROM sim), 0.0)          AS matched_sim,
        (SELECT count(*) FROM recovered_view) * 4.0            AS recovered_cells,
        (SELECT count(*) FROM sales_profile)  * 4.0            AS truth_cells
)
SELECT
    matched_sim                                                    AS matched_cell_sim,
    recovered_cells,
    truth_cells,
    matched_sim / NULLIF(recovered_cells, 0)                       AS precision,
    matched_sim / NULLIF(truth_cells, 0)                          AS recall,
    2 * matched_sim / NULLIF(recovered_cells + truth_cells, 0)     AS f1_score
FROM agg;
