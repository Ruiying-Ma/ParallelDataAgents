import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)

expressions = [
    "hd_dep_count >= 3",
    "hd_dep_count >= 4",
    "hd_dep_count >= 5",
    "cd_dep_count >= 3",
    "cd_dep_employed_count >= 5",
    "ext_discount_amt >= 538",
    "ext_discount_amt >= 2193",
    "sales_price >= 30",
    "sales_price >= 58",
    "quantity >= 48",
    "i_category = 'Books'",
    "i_category = 'Jewelry'",
    "i_category IN ('Books', 'Jewelry')",
    "channel = 'web'",
    "channel = 'store'",
]

con.loop(
    """
    WITH all_sales AS (
        SELECT ss.ss_net_paid AS net_paid, cd.cd_gender AS gender, 'store' AS channel,
               ss.ss_quantity AS quantity, ss.ss_sales_price AS sales_price,
               ss.ss_ext_discount_amt AS ext_discount_amt, i.i_category,
               hd.hd_dep_count, cd.cd_dep_count, cd.cd_dep_employed_count
        FROM store_sales ss
        JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
        JOIN item i ON i.i_item_sk = ss.ss_item_sk
        WHERE ss.ss_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT cs.cs_net_paid, cd.cd_gender, 'catalog', cs.cs_quantity,
               cs.cs_sales_price, cs.cs_ext_discount_amt, i.i_category,
               hd.hd_dep_count, cd.cd_dep_count, cd.cd_dep_employed_count
        FROM catalog_sales cs
        JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
        JOIN item i ON i.i_item_sk = cs.cs_item_sk
        WHERE cs.cs_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT ws.ws_net_paid, cd.cd_gender, 'web', ws.ws_quantity,
               ws.ws_sales_price, ws.ws_ext_discount_amt, i.i_category,
               hd.hd_dep_count, cd.cd_dep_count, cd.cd_dep_employed_count
        FROM web_sales ws
        JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = ws.ws_bill_hdemo_sk
        JOIN item i ON i.i_item_sk = ws.ws_item_sk
        WHERE ws.ws_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
    ), dist AS (
        SELECT CAST(COALESCE(({a}), FALSE) AS INTEGER) AS attr_a,
               CAST(COALESCE(({b}), FALSE) AS INTEGER) AS attr_b,
               CAST(COALESCE(({c}), FALSE) AS INTEGER) AS attr_c,
               100.0 * SUM(net_paid) FILTER (WHERE gender = 'F')
                   / SUM(SUM(net_paid) FILTER (WHERE gender = 'F')) OVER () AS f_pct,
               100.0 * SUM(net_paid) FILTER (WHERE gender = 'M')
                   / SUM(SUM(net_paid) FILTER (WHERE gender = 'M')) OVER () AS m_pct
        FROM all_sales
        GROUP BY attr_a, attr_b, attr_c
    )
    SELECT CASE WHEN COUNT(*) = 8 THEN AVG(ABS(f_pct - m_pct)) END AS avg_diff,
           MIN(LEAST(f_pct, m_pct)) AS min_gender_group_pct,
           COUNT(*) AS group_count
    FROM dist
    """,
    a=expressions,
    b=expressions,
    c=expressions,
    where=lambda a, b, c: a != b and a != c and b != c,
    distinct=True,
    top_k=0.01,
    order_by=[("avg_diff", "desc")],
)
