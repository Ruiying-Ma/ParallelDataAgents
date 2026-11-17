import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)

prefix = r"""
WITH all_sales AS (
    SELECT cd.cd_gender AS gender, CAST(ss.ss_net_paid AS DOUBLE) AS net_paid,
        'store' AS sales_channel, cd.cd_marital_status, cd.cd_education_status,
        cd.cd_credit_rating, cd.cd_dep_count, cd.cd_dep_employed_count,
        cd.cd_dep_college_count, hd.hd_buy_potential, hd.hd_dep_count,
        hd.hd_vehicle_count, c.c_preferred_cust_flag, c.c_birth_month,
        c.c_birth_country, ca.ca_location_type, ca.ca_gmt_offset,
        i.i_category, i.i_class, i.i_size, i.i_units, i.i_container,
        p.p_discount_active, p.p_channel_email, p.p_channel_catalog,
        p.p_channel_tv, p.p_channel_event, d.d_weekend, d.d_holiday,
        d.d_following_holiday, d.d_moy, d.d_qoy
    FROM store_sales ss
    JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
    LEFT JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
    LEFT JOIN item i ON i.i_item_sk = ss.ss_item_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
    LEFT JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    UNION ALL
    SELECT cd.cd_gender, CAST(cs.cs_net_paid AS DOUBLE), 'catalog',
        cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
        cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
        hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
        c.c_preferred_cust_flag, c.c_birth_month, c.c_birth_country,
        ca.ca_location_type, ca.ca_gmt_offset, i.i_category, i.i_class,
        i.i_size, i.i_units, i.i_container, p.p_discount_active,
        p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
        p.p_channel_event, d.d_weekend, d.d_holiday,
        d.d_following_holiday, d.d_moy, d.d_qoy
    FROM catalog_sales cs
    JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
    LEFT JOIN customer c ON c.c_customer_sk = cs.cs_bill_customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = cs.cs_bill_addr_sk
    LEFT JOIN item i ON i.i_item_sk = cs.cs_item_sk
    LEFT JOIN promotion p ON p.p_promo_sk = cs.cs_promo_sk
    LEFT JOIN date_dim d ON d.d_date_sk = cs.cs_sold_date_sk
    UNION ALL
    SELECT cd.cd_gender, CAST(ws.ws_net_paid AS DOUBLE), 'web',
        cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
        cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
        hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
        c.c_preferred_cust_flag, c.c_birth_month, c.c_birth_country,
        ca.ca_location_type, ca.ca_gmt_offset, i.i_category, i.i_class,
        i.i_size, i.i_units, i.i_container, p.p_discount_active,
        p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
        p.p_channel_event, d.d_weekend, d.d_holiday,
        d.d_following_holiday, d.d_moy, d.d_qoy
    FROM web_sales ws
    JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ws.ws_bill_hdemo_sk
    LEFT JOIN customer c ON c.c_customer_sk = ws.ws_bill_customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ws.ws_bill_addr_sk
    LEFT JOIN item i ON i.i_item_sk = ws.ws_item_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ws.ws_promo_sk
    LEFT JOIN date_dim d ON d.d_date_sk = ws.ws_sold_date_sk
)
"""

candidates = [
    "CASE WHEN sales_channel = 'store' THEN 1 ELSE 0 END",
    "CASE WHEN sales_channel = 'web' THEN 1 ELSE 0 END",
    "CASE WHEN sales_channel = 'catalog' THEN 1 ELSE 0 END",
    "CASE WHEN cd_marital_status = 'M' THEN 1 ELSE 0 END",
    "CASE WHEN cd_marital_status IN ('M','S') THEN 1 ELSE 0 END",
    "CASE WHEN cd_education_status IN ('4 yr Degree','Advanced Degree') THEN 1 ELSE 0 END",
    "CASE WHEN cd_education_status IN ('College','4 yr Degree','Advanced Degree') THEN 1 ELSE 0 END",
    "CASE WHEN cd_credit_rating IN ('High Risk','Unknown') THEN 1 ELSE 0 END",
    "CASE WHEN cd_credit_rating IN ('Good','Low Risk') THEN 1 ELSE 0 END",
    "CASE WHEN cd_dep_count > 0 THEN 1 ELSE 0 END",
    "CASE WHEN cd_dep_count >= 3 THEN 1 ELSE 0 END",
    "CASE WHEN cd_dep_employed_count > 0 THEN 1 ELSE 0 END",
    "CASE WHEN cd_dep_college_count > 0 THEN 1 ELSE 0 END",
    "CASE WHEN hd_buy_potential IN ('5001-10000','10001-50000','50001-100000','100001-500000','500001-1000000','1000000+') THEN 1 ELSE 0 END",
    "CASE WHEN hd_dep_count > 0 THEN 1 ELSE 0 END",
    "CASE WHEN hd_vehicle_count > 0 THEN 1 ELSE 0 END",
    "CASE WHEN hd_vehicle_count >= 3 THEN 1 ELSE 0 END",
    "CASE WHEN c_preferred_cust_flag = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN c_birth_month BETWEEN 4 AND 9 THEN 1 ELSE 0 END",
    "CASE WHEN c_birth_country = 'UNITED STATES' THEN 1 ELSE 0 END",
    "CASE WHEN ca_location_type = 'residential' THEN 1 ELSE 0 END",
    "CASE WHEN ca_location_type = 'single family' THEN 1 ELSE 0 END",
    "CASE WHEN ca_gmt_offset <= -6 THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Women' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Men' THEN 1 ELSE 0 END",
    "CASE WHEN i_category IN ('Women','Jewelry','Shoes') THEN 1 ELSE 0 END",
    "CASE WHEN i_category IN ('Men','Sports','Electronics') THEN 1 ELSE 0 END",
    "CASE WHEN i_category IN ('Women','Men','Children') THEN 1 ELSE 0 END",
    "CASE WHEN i_size IN ('small','medium') THEN 1 ELSE 0 END",
    "CASE WHEN i_units IN ('Each','Box') THEN 1 ELSE 0 END",
    "CASE WHEN i_container IN ('box','case','carton') THEN 1 ELSE 0 END",
    "CASE WHEN p_discount_active = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN p_channel_email = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN p_channel_catalog = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN p_channel_tv = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN p_channel_event = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN d_weekend = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN d_holiday = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN d_following_holiday = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN d_moy IN (11,12) THEN 1 ELSE 0 END",
    "CASE WHEN d_qoy IN (3,4) THEN 1 ELSE 0 END",
]

con.loop(
    r"""
    WITH dist AS (
        SELECT {candidate} AS bucket,
            100.0 * SUM(net_paid) FILTER (WHERE gender = 'F')
                / SUM(SUM(net_paid) FILTER (WHERE gender = 'F')) OVER () AS f_pct,
            100.0 * SUM(net_paid) FILTER (WHERE gender = 'M')
                / SUM(SUM(net_paid) FILTER (WHERE gender = 'M')) OVER () AS m_pct
        FROM all_sales
        WHERE gender IN ('F', 'M')
        GROUP BY bucket
    )
    SELECT AVG(ABS(f_pct - m_pct)) AS avg_diff FROM dist
    """,
    prefix=prefix, candidate=candidates, top_k=0.25,
    order_by=[("avg_diff", "desc")],
)
