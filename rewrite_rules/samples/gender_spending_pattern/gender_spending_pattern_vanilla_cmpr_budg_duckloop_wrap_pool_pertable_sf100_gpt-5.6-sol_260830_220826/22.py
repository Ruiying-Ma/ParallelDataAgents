import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)
prefix = """
WITH all_sales AS (
    SELECT ss_quantity AS quantity, ss_sales_price AS sales_price,
           ss_ext_discount_amt AS discount_amt, ss_coupon_amt AS coupon_amt,
           i.i_category, i.i_class, i.i_color, i.i_size, i.i_units, i.i_container,
           d.d_moy, d.d_dow, d.d_holiday, d.d_weekend,
           t.t_hour, t.t_shift, t.t_meal_time,
           p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
           p.p_channel_event, p.p_discount_active,
           'store' AS sales_channel
    FROM store_sales ss
    JOIN item i ON i.i_item_sk = ss.ss_item_sk
    JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    JOIN time_dim t ON t.t_time_sk = ss.ss_sold_time_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
    UNION ALL
    SELECT cs_quantity, cs_sales_price, cs_ext_discount_amt, cs_coupon_amt,
           i.i_category, i.i_class, i.i_color, i.i_size, i.i_units, i.i_container,
           d.d_moy, d.d_dow, d.d_holiday, d.d_weekend,
           t.t_hour, t.t_shift, t.t_meal_time,
           p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
           p.p_channel_event, p.p_discount_active,
           'catalog'
    FROM catalog_sales cs
    JOIN item i ON i.i_item_sk = cs.cs_item_sk
    JOIN date_dim d ON d.d_date_sk = cs.cs_sold_date_sk
    JOIN time_dim t ON t.t_time_sk = cs.cs_sold_time_sk
    LEFT JOIN promotion p ON p.p_promo_sk = cs.cs_promo_sk
    UNION ALL
    SELECT ws_quantity, ws_sales_price, ws_ext_discount_amt, ws_coupon_amt,
           i.i_category, i.i_class, i.i_color, i.i_size, i.i_units, i.i_container,
           d.d_moy, d.d_dow, d.d_holiday, d.d_weekend,
           t.t_hour, t.t_shift, t.t_meal_time,
           p.p_channel_email, p.p_channel_catalog, p.p_channel_tv,
           p.p_channel_event, p.p_discount_active,
           'web'
    FROM web_sales ws
    JOIN item i ON i.i_item_sk = ws.ws_item_sk
    JOIN date_dim d ON d.d_date_sk = ws.ws_sold_date_sk
    JOIN time_dim t ON t.t_time_sk = ws.ws_sold_time_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ws.ws_promo_sk
)
"""
con.loop(
    """SELECT COUNT(*) AS n, COUNT(DISTINCT {col}) AS ndv,
              MIN(CAST({col} AS VARCHAR)) AS min_v,
              MAX(CAST({col} AS VARCHAR)) AS max_v,
              approx_top_k(CAST({col} AS VARCHAR), 12) AS top_values
       FROM all_sales""",
    prefix=prefix,
    col=[
        "quantity",
        "sales_price",
        "discount_amt",
        "coupon_amt",
        "i_category",
        "i_class",
        "i_color",
        "i_size",
        "i_units",
        "i_container",
        "d_moy",
        "d_dow",
        "d_holiday",
        "d_weekend",
        "t_hour",
        "t_shift",
        "t_meal_time",
        "p_channel_email",
        "p_channel_catalog",
        "p_channel_tv",
        "p_channel_event",
        "p_discount_active",
        "sales_channel",
    ],
    order_by=[("ndv", "asc")],
    top_k=0.35,
)
