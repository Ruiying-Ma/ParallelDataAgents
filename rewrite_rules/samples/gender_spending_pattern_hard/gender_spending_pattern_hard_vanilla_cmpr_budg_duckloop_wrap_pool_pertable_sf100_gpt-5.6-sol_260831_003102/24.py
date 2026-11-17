import duckdb

con = duckdb.connect(
    "db.duckdb",
    read_only=True,
    memory_limit="8GB",
    threads=6,
)

prefix = """
WITH all_sales AS (
    SELECT cd.cd_gender AS gender, ss.ss_net_paid AS net_paid, 'store' AS channel,
           i.i_category, i.i_class, i.i_brand, i.i_size, i.i_color, i.i_units, i.i_container,
           p.p_channel_dmail, p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
           p.p_channel_radio, p.p_channel_press, p.p_channel_event, p.p_channel_demo,
           p.p_purpose, p.p_discount_active,
           d.d_day_name, d.d_holiday, d.d_weekend, d.d_following_holiday, d.d_moy,
           cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
           cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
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
           i.i_category, i.i_class, i.i_brand, i.i_size, i.i_color, i.i_units, i.i_container,
           p.p_channel_dmail, p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
           p.p_channel_radio, p.p_channel_press, p.p_channel_event, p.p_channel_demo,
           p.p_purpose, p.p_discount_active,
           d.d_day_name, d.d_holiday, d.d_weekend, d.d_following_holiday, d.d_moy,
           cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
           cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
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
           i.i_category, i.i_class, i.i_brand, i.i_size, i.i_color, i.i_units, i.i_container,
           p.p_channel_dmail, p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
           p.p_channel_radio, p.p_channel_press, p.p_channel_event, p.p_channel_demo,
           p.p_purpose, p.p_discount_active,
           d.d_day_name, d.d_holiday, d.d_weekend, d.d_following_holiday, d.d_moy,
           cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
           cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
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

columns = [
    "channel",
    "i_category",
    "i_class",
    "i_brand",
    "i_size",
    "i_color",
    "i_units",
    "i_container",
    "p_channel_dmail",
    "p_channel_email",
    "p_channel_catalog",
    "p_channel_tv",
    "p_channel_radio",
    "p_channel_press",
    "p_channel_event",
    "p_channel_demo",
    "p_purpose",
    "p_discount_active",
    "d_day_name",
    "d_holiday",
    "d_weekend",
    "d_following_holiday",
    "d_moy",
    "cd_marital_status",
    "cd_education_status",
    "cd_credit_rating",
    "cd_purchase_estimate",
    "cd_dep_count",
    "cd_dep_employed_count",
    "cd_dep_college_count",
    "hd_buy_potential",
    "hd_dep_count",
    "hd_vehicle_count",
]

con.loop(
    """
    WITH totals AS (
        SELECT gender, SUM(net_paid) AS total_paid
        FROM all_sales GROUP BY gender
    ), shares AS (
        SELECT CAST({column} AS VARCHAR) AS value,
               100.0 * SUM(net_paid) FILTER (WHERE gender='F') /
                   (SELECT total_paid FROM totals WHERE gender='F') AS f_pct,
               100.0 * SUM(net_paid) FILTER (WHERE gender='M') /
                   (SELECT total_paid FROM totals WHERE gender='M') AS m_pct
        FROM all_sales
        GROUP BY {column}
    )
    SELECT arg_max(value, ABS(f_pct-m_pct)) AS strongest_value,
           MAX(ABS(f_pct-m_pct)) AS max_binary_gap,
           COUNT(*) AS distinct_values
    FROM shares
    """,
    prefix=prefix,
    column=columns,
    top_k=0.3,
    order_by=[("max_binary_gap", "desc")],
)
