import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)

prefix = """
WITH all_sales AS (
    SELECT cd.cd_gender AS gender, ss.ss_net_paid AS net_paid, 'store' AS channel,
           ss.ss_quantity AS quantity, ss.ss_sales_price AS sales_price,
           ss.ss_list_price AS list_price, ss.ss_ext_discount_amt AS discount_amt,
           ss.ss_coupon_amt AS coupon_amt, ss.ss_net_profit AS net_profit,
           i.i_category, i.i_size,
           p.p_channel_dmail, p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
           p.p_channel_radio, p.p_channel_press, p.p_channel_event, p.p_channel_demo,
           p.p_discount_active,
           d.d_day_name, d.d_holiday, d.d_weekend, d.d_moy,
           cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
           cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count,
           hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count
    FROM store_sales ss
    JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
    JOIN item i ON i.i_item_sk = ss.ss_item_sk
    JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
    WHERE cd.cd_gender IN ('F', 'M') AND ss.ss_net_paid IS NOT NULL
    UNION ALL
    SELECT cd.cd_gender, cs.cs_net_paid, 'catalog',
           cs.cs_quantity, cs.cs_sales_price, cs.cs_list_price, cs.cs_ext_discount_amt,
           cs.cs_coupon_amt, cs.cs_net_profit,
           i.i_category, i.i_size,
           p.p_channel_dmail, p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
           p.p_channel_radio, p.p_channel_press, p.p_channel_event, p.p_channel_demo,
           p.p_discount_active,
           d.d_day_name, d.d_holiday, d.d_weekend, d.d_moy,
           cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
           cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count,
           hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count
    FROM catalog_sales cs
    JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
    JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
    JOIN item i ON i.i_item_sk = cs.cs_item_sk
    JOIN date_dim d ON d.d_date_sk = cs.cs_sold_date_sk
    LEFT JOIN promotion p ON p.p_promo_sk = cs.cs_promo_sk
    WHERE cd.cd_gender IN ('F', 'M') AND cs.cs_net_paid IS NOT NULL
    UNION ALL
    SELECT cd.cd_gender, ws.ws_net_paid, 'web',
           ws.ws_quantity, ws.ws_sales_price, ws.ws_list_price, ws.ws_ext_discount_amt,
           ws.ws_coupon_amt, ws.ws_net_profit,
           i.i_category, i.i_size,
           p.p_channel_dmail, p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
           p.p_channel_radio, p.p_channel_press, p.p_channel_event, p.p_channel_demo,
           p.p_discount_active,
           d.d_day_name, d.d_holiday, d.d_weekend, d.d_moy,
           cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
           cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count,
           hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count
    FROM web_sales ws
    JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
    JOIN household_demographics hd ON hd.hd_demo_sk = ws.ws_bill_hdemo_sk
    JOIN item i ON i.i_item_sk = ws.ws_item_sk
    JOIN date_dim d ON d.d_date_sk = ws.ws_sold_date_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ws.ws_promo_sk
    WHERE cd.cd_gender IN ('F', 'M') AND ws.ws_net_paid IS NOT NULL
)
"""

candidates = {
    "channel_store": ("channel", "CASE WHEN channel = 'store' THEN 1 ELSE 0 END"),
    "channel_web": ("channel", "CASE WHEN channel = 'web' THEN 1 ELSE 0 END"),
    "category_women": (
        "i_category",
        "CASE WHEN i_category = 'Women' THEN 1 ELSE 0 END",
    ),
    "category_men": ("i_category", "CASE WHEN i_category = 'Men' THEN 1 ELSE 0 END"),
    "category_jewelry": (
        "i_category",
        "CASE WHEN i_category = 'Jewelry' THEN 1 ELSE 0 END",
    ),
    "category_electronics": (
        "i_category",
        "CASE WHEN i_category = 'Electronics' THEN 1 ELSE 0 END",
    ),
    "category_books": (
        "i_category",
        "CASE WHEN i_category = 'Books' THEN 1 ELSE 0 END",
    ),
    "category_sports": (
        "i_category",
        "CASE WHEN i_category = 'Sports' THEN 1 ELSE 0 END",
    ),
    "size_large": (
        "i_size",
        "CASE WHEN i_size IN ('large','extra large') THEN 1 ELSE 0 END",
    ),
    "size_small": (
        "i_size",
        "CASE WHEN i_size IN ('small','petite') THEN 1 ELSE 0 END",
    ),
    "weekend": ("d_weekend", "CASE WHEN d_weekend = 'Y' THEN 1 ELSE 0 END"),
    "holiday": ("d_holiday", "CASE WHEN d_holiday = 'Y' THEN 1 ELSE 0 END"),
    "late_year": ("d_moy", "CASE WHEN d_moy >= 7 THEN 1 ELSE 0 END"),
    "fri_to_sun": (
        "d_day_name",
        "CASE WHEN d_day_name IN ('Friday','Saturday','Sunday') THEN 1 ELSE 0 END",
    ),
    "promo_discount": (
        "p_discount_active",
        "CASE WHEN p_discount_active = 'Y' THEN 1 ELSE 0 END",
    ),
    "promo_email": (
        "p_channel_email",
        "CASE WHEN p_channel_email = 'Y' THEN 1 ELSE 0 END",
    ),
    "promo_catalog": (
        "p_channel_catalog",
        "CASE WHEN p_channel_catalog = 'Y' THEN 1 ELSE 0 END",
    ),
    "promo_tv": ("p_channel_tv", "CASE WHEN p_channel_tv = 'Y' THEN 1 ELSE 0 END"),
    "promo_event": (
        "p_channel_event",
        "CASE WHEN p_channel_event = 'Y' THEN 1 ELSE 0 END",
    ),
    "quantity_high": ("quantity", "CASE WHEN quantity >= 51 THEN 1 ELSE 0 END"),
    "sales_price_high": (
        "sales_price",
        "CASE WHEN sales_price >= 32.77 THEN 1 ELSE 0 END",
    ),
    "list_price_high": (
        "list_price",
        "CASE WHEN list_price >= 84.88 THEN 1 ELSE 0 END",
    ),
    "discount_high": (
        "discount_amt",
        "CASE WHEN discount_amt >= 558.24 THEN 1 ELSE 0 END",
    ),
    "coupon_used": ("coupon_amt", "CASE WHEN coupon_amt > 0 THEN 1 ELSE 0 END"),
    "profitable": ("net_profit", "CASE WHEN net_profit > 0 THEN 1 ELSE 0 END"),
    "married": (
        "cd_marital_status",
        "CASE WHEN cd_marital_status = 'M' THEN 1 ELSE 0 END",
    ),
    "college_degree": (
        "cd_education_status",
        "CASE WHEN cd_education_status IN ('2 yr Degree','4 yr Degree','Advanced Degree') THEN 1 ELSE 0 END",
    ),
    "credit_risk": (
        "cd_credit_rating",
        "CASE WHEN cd_credit_rating IN ('High Risk','Unknown') THEN 1 ELSE 0 END",
    ),
    "purchase_est_high": (
        "cd_purchase_estimate",
        "CASE WHEN cd_purchase_estimate >= 5500 THEN 1 ELSE 0 END",
    ),
    "customer_deps_high": (
        "cd_dep_count",
        "CASE WHEN cd_dep_count >= 3 THEN 1 ELSE 0 END",
    ),
    "employed_deps_high": (
        "cd_dep_employed_count",
        "CASE WHEN cd_dep_employed_count >= 3 THEN 1 ELSE 0 END",
    ),
    "buy_potential_high": (
        "hd_buy_potential",
        "CASE WHEN hd_buy_potential IN ('5001-10000','>10000') THEN 1 ELSE 0 END",
    ),
    "household_deps_high": (
        "hd_dep_count",
        "CASE WHEN hd_dep_count >= 5 THEN 1 ELSE 0 END",
    ),
    "vehicles_high": (
        "hd_vehicle_count",
        "CASE WHEN hd_vehicle_count >= 1 THEN 1 ELSE 0 END",
    ),
}

names = list(candidates)
expressions = {name: candidates[name][1] for name in names}
sources = {candidates[name][1]: candidates[name][0] for name in names}
ordered = {candidates[name][1]: index for index, name in enumerate(names)}
values = list(expressions.values())

con.loop(
    """
    WITH dist0 AS (
        SELECT {attr1} AS attr1, {attr2} AS attr2, {attr3} AS attr3,
               SUM(net_paid) FILTER (WHERE gender='F') AS f_paid,
               SUM(net_paid) FILTER (WHERE gender='M') AS m_paid
        FROM all_sales
        GROUP BY attr1, attr2, attr3
    ), dist AS (
        SELECT *,
               100.0 * f_paid / SUM(f_paid) OVER () AS f_pct,
               100.0 * m_paid / SUM(m_paid) OVER () AS m_pct
        FROM dist0
    )
    SELECT AVG(ABS(f_pct-m_pct)) AS avg_diff,
           MIN(ABS(f_pct-m_pct)) AS min_diff,
           MAX(ABS(f_pct-m_pct)) AS max_diff,
           COUNT(*) AS group_count
    FROM dist
    """,
    prefix=prefix,
    attr1=values,
    attr2=values,
    attr3=values,
    where=lambda attr1, attr2, attr3: (
        ordered[attr1] < ordered[attr2] < ordered[attr3]
        and len({sources[attr1], sources[attr2], sources[attr3]}) == 3
    ),
    top_k=0.01,
    order_by=[("avg_diff", "desc"), ("min_diff", "desc")],
)
