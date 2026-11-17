import duckdb
con = duckdb.connect('db.duckdb', read_only=True, memory_limit='6GB', threads=6)
prefix = r"""
WITH all_sales AS MATERIALIZED (
    SELECT ss_net_paid::DOUBLE AS net_paid, cd_gender AS gender,
           'store' AS channel, cd_marital_status, cd_education_status,
           cd_purchase_estimate, cd_credit_rating, cd_dep_count,
           cd_dep_employed_count, cd_dep_college_count,
           hd_buy_potential, hd_dep_count, hd_vehicle_count,
           ib_lower_bound, ib_upper_bound,
           i_current_price::DOUBLE AS item_price, i_category, i_class,
           i_size, i_color, i_units, i_container,
           d_dow, d_moy, d_qoy, d_holiday, d_weekend,
           ss_quantity AS quantity, ss_ext_discount_amt::DOUBLE AS discount_amt,
           ss_coupon_amt::DOUBLE AS coupon_amt,
           p_discount_active, p_purpose,
           p_channel_email, p_channel_catalog, p_channel_tv, p_channel_event
    FROM store_sales
    JOIN customer_demographics ON cd_demo_sk = ss_cdemo_sk
    JOIN household_demographics ON hd_demo_sk = ss_hdemo_sk
    LEFT JOIN income_band ON ib_income_band_sk = hd_income_band_sk
    JOIN item ON i_item_sk = ss_item_sk
    JOIN date_dim ON d_date_sk = ss_sold_date_sk
    LEFT JOIN promotion ON p_promo_sk = ss_promo_sk
    UNION ALL
    SELECT cs_net_paid::DOUBLE, cd_gender, 'catalog', cd_marital_status, cd_education_status,
           cd_purchase_estimate, cd_credit_rating, cd_dep_count,
           cd_dep_employed_count, cd_dep_college_count,
           hd_buy_potential, hd_dep_count, hd_vehicle_count,
           ib_lower_bound, ib_upper_bound,
           i_current_price::DOUBLE, i_category, i_class,
           i_size, i_color, i_units, i_container,
           d_dow, d_moy, d_qoy, d_holiday, d_weekend,
           cs_quantity, cs_ext_discount_amt::DOUBLE, cs_coupon_amt::DOUBLE,
           p_discount_active, p_purpose,
           p_channel_email, p_channel_catalog, p_channel_tv, p_channel_event
    FROM catalog_sales
    JOIN customer_demographics ON cd_demo_sk = cs_bill_cdemo_sk
    JOIN household_demographics ON hd_demo_sk = cs_bill_hdemo_sk
    LEFT JOIN income_band ON ib_income_band_sk = hd_income_band_sk
    JOIN item ON i_item_sk = cs_item_sk
    JOIN date_dim ON d_date_sk = cs_sold_date_sk
    LEFT JOIN promotion ON p_promo_sk = cs_promo_sk
    UNION ALL
    SELECT ws_net_paid::DOUBLE, cd_gender, 'web', cd_marital_status, cd_education_status,
           cd_purchase_estimate, cd_credit_rating, cd_dep_count,
           cd_dep_employed_count, cd_dep_college_count,
           hd_buy_potential, hd_dep_count, hd_vehicle_count,
           ib_lower_bound, ib_upper_bound,
           i_current_price::DOUBLE, i_category, i_class,
           i_size, i_color, i_units, i_container,
           d_dow, d_moy, d_qoy, d_holiday, d_weekend,
           ws_quantity, ws_ext_discount_amt::DOUBLE, ws_coupon_amt::DOUBLE,
           p_discount_active, p_purpose,
           p_channel_email, p_channel_catalog, p_channel_tv, p_channel_event
    FROM web_sales
    JOIN customer_demographics ON cd_demo_sk = ws_bill_cdemo_sk
    JOIN household_demographics ON hd_demo_sk = ws_bill_hdemo_sk
    LEFT JOIN income_band ON ib_income_band_sk = hd_income_band_sk
    JOIN item ON i_item_sk = ws_item_sk
    JOIN date_dim ON d_date_sk = ws_sold_date_sk
    LEFT JOIN promotion ON p_promo_sk = ws_promo_sk
)
"""
con.loop(
    r"""
    SELECT COUNT(DISTINCT {col}) AS distinct_n,
           (SELECT string_agg(val || ':' || n::VARCHAR, ', ' ORDER BY n DESC, val)
            FROM (SELECT COALESCE(CAST({col} AS VARCHAR), '<NULL>') val, COUNT(*) n
                  FROM all_sales GROUP BY 1 ORDER BY n DESC LIMIT 12)) AS top_values
    FROM all_sales
    """,
    prefix=prefix,
    col=['channel','cd_marital_status','cd_education_status','cd_credit_rating',
         'hd_buy_potential','i_category','i_class','i_size','i_color','i_units',
         'i_container','d_dow','d_moy','d_qoy','d_holiday','d_weekend',
         'p_discount_active','p_purpose','p_channel_email','p_channel_catalog',
         'p_channel_tv','p_channel_event'],
    order_by=[('distinct_n','asc')], top_k=0.999
)
con.loop(
    r"""
    SELECT MIN({col})::DOUBLE AS min_value,
           quantile_cont({col}, 0.25)::DOUBLE AS q25,
           quantile_cont({col}, 0.5)::DOUBLE AS median,
           quantile_cont({col}, 0.75)::DOUBLE AS q75,
           MAX({col})::DOUBLE AS max_value
    FROM all_sales
    """,
    prefix=prefix,
    col=['cd_purchase_estimate','cd_dep_count','cd_dep_employed_count',
         'cd_dep_college_count','hd_dep_count','hd_vehicle_count',
         'ib_lower_bound','ib_upper_bound','item_price','quantity',
         'discount_amt','coupon_amt'],
    order_by=[('median','asc')], top_k=0.999
)
