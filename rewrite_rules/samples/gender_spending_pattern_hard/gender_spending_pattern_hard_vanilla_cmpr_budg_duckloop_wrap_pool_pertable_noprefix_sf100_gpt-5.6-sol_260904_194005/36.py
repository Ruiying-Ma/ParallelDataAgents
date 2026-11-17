import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)

expressions = [
    "channel = 'store'",
    "channel = 'web'",
    "quantity >= 51",
    "wholesale_cost >= 51",
    "list_price >= 85",
    "sales_price >= 33",
    "ext_discount_amt >= 538",
    "coupon_amt > 0",
    "ext_tax >= 32",
    "i_current_price >= 50",
    "i_category = 'Women'",
    "i_category = 'Men'",
    "i_category IN ('Women', 'Jewelry', 'Shoes')",
    "i_category IN ('Home', 'Children')",
    "i_category IN ('Books', 'Music', 'Electronics')",
    "d_weekend = 'Y'",
    "d_holiday = 'Y'",
    "d_moy >= 7",
    "promo_present",
    "p_discount_active = 'Y'",
    "p_channel_email = 'Y'",
    "p_channel_catalog = 'Y'",
    "p_channel_tv = 'Y'",
    "ca_location_type = 'Single family'",
]

con.loop(
    """
    WITH all_sales AS (
        SELECT ss.ss_net_paid AS net_paid, cd.cd_gender AS gender, 'store' AS channel,
               ss.ss_quantity AS quantity, ss.ss_wholesale_cost AS wholesale_cost,
               ss.ss_list_price AS list_price, ss.ss_sales_price AS sales_price,
               ss.ss_ext_discount_amt AS ext_discount_amt, ss.ss_coupon_amt AS coupon_amt,
               ss.ss_ext_tax AS ext_tax,
               i.i_current_price, i.i_category,
               d.d_weekend, d.d_holiday, d.d_moy,
               ss.ss_promo_sk IS NOT NULL AS promo_present,
               p.p_discount_active, p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
               ca.ca_location_type
        FROM store_sales ss
        JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
        JOIN item i ON i.i_item_sk = ss.ss_item_sk
        JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
        LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
        LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
        WHERE ss.ss_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT cs.cs_net_paid, cd.cd_gender, 'catalog',
               cs.cs_quantity, cs.cs_wholesale_cost, cs.cs_list_price, cs.cs_sales_price,
               cs.cs_ext_discount_amt, cs.cs_coupon_amt, cs.cs_ext_tax,
               i.i_current_price, i.i_category,
               d.d_weekend, d.d_holiday, d.d_moy,
               cs.cs_promo_sk IS NOT NULL,
               p.p_discount_active, p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
               ca.ca_location_type
        FROM catalog_sales cs
        JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
        JOIN item i ON i.i_item_sk = cs.cs_item_sk
        JOIN date_dim d ON d.d_date_sk = cs.cs_sold_date_sk
        LEFT JOIN promotion p ON p.p_promo_sk = cs.cs_promo_sk
        LEFT JOIN customer_address ca ON ca.ca_address_sk = cs.cs_bill_addr_sk
        WHERE cs.cs_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT ws.ws_net_paid, cd.cd_gender, 'web',
               ws.ws_quantity, ws.ws_wholesale_cost, ws.ws_list_price, ws.ws_sales_price,
               ws.ws_ext_discount_amt, ws.ws_coupon_amt, ws.ws_ext_tax,
               i.i_current_price, i.i_category,
               d.d_weekend, d.d_holiday, d.d_moy,
               ws.ws_promo_sk IS NOT NULL,
               p.p_discount_active, p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
               ca.ca_location_type
        FROM web_sales ws
        JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
        JOIN item i ON i.i_item_sk = ws.ws_item_sk
        JOIN date_dim d ON d.d_date_sk = ws.ws_sold_date_sk
        LEFT JOIN promotion p ON p.p_promo_sk = ws.ws_promo_sk
        LEFT JOIN customer_address ca ON ca.ca_address_sk = ws.ws_bill_addr_sk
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
    top_k=0.005,
    order_by=[("avg_diff", "desc")],
)
