import duckdb

con = duckdb.connect(
    "db.duckdb",
    read_only=True,
    memory_limit="12GB",
    threads=6,
)

con.execute(
    """
    WITH all_sales AS (
        SELECT
            'store' AS channel,
            cd.cd_gender AS gender,
            ss.ss_net_paid AS net_paid,
            i.i_current_price
        FROM store_sales ss
        JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
        JOIN item i ON i.i_item_sk = ss.ss_item_sk
        WHERE cd.cd_gender IN ('F', 'M')
          AND ss.ss_net_paid IS NOT NULL
          AND i.i_current_price IS NOT NULL

        UNION ALL

        SELECT
            'catalog', cd.cd_gender, cs.cs_net_paid, i.i_current_price
        FROM catalog_sales cs
        JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
        JOIN item i ON i.i_item_sk = cs.cs_item_sk
        WHERE cd.cd_gender IN ('F', 'M')
          AND cs.cs_net_paid IS NOT NULL
          AND i.i_current_price IS NOT NULL

        UNION ALL

        SELECT
            'web', cd.cd_gender, ws.ws_net_paid, i.i_current_price
        FROM web_sales ws
        JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
        JOIN item i ON i.i_item_sk = ws.ws_item_sk
        WHERE cd.cd_gender IN ('F', 'M')
          AND ws.ws_net_paid IS NOT NULL
          AND i.i_current_price IS NOT NULL
    ), price_cutoff AS (
        SELECT MEDIAN(i_current_price) AS median_item_price
        FROM all_sales
    ), binned_sales AS (
        SELECT
            gender,
            net_paid,
            CASE WHEN channel = 'store' THEN 0 ELSE 1 END AS remote_channel,
            CASE WHEN i_current_price >= median_item_price THEN 1 ELSE 0 END AS high_item_price
        FROM all_sales
        CROSS JOIN price_cutoff
    ), dist AS (
        SELECT
            remote_channel,
            high_item_price,
            100.0 * SUM(net_paid) FILTER (WHERE gender = 'F')
                  / (SELECT SUM(net_paid) FROM binned_sales WHERE gender = 'F') AS F_pct,
            100.0 * SUM(net_paid) FILTER (WHERE gender = 'M')
                  / (SELECT SUM(net_paid) FROM binned_sales WHERE gender = 'M') AS M_pct
        FROM binned_sales
        GROUP BY remote_channel, high_item_price
    ), diffs AS (
        SELECT *, ABS(F_pct - M_pct) AS diff
        FROM dist
    )
    SELECT AVG(diff) AS avg_diff
    FROM diffs
    """
).df()
