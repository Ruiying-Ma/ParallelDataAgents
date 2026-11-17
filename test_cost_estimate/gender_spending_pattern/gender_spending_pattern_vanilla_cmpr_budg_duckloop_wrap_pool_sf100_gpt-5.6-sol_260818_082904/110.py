import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)

prefix = """
WITH raw_sales AS (
    SELECT 'store' AS channel, ss_net_paid AS net_paid, ss_quantity AS quantity,
        ss_sold_time_sk AS time_sk, ss_item_sk AS item_sk,
        ss_customer_sk AS customer_sk, ss_cdemo_sk AS cdemo_sk,
        ss_hdemo_sk AS hdemo_sk, ss_addr_sk AS addr_sk,
        ss_promo_sk AS promo_sk, ss_sold_date_sk AS sold_date_sk
    FROM store_sales
    UNION ALL
    SELECT 'catalog', cs_net_paid, cs_quantity, cs_sold_time_sk, cs_item_sk,
        cs_bill_customer_sk, cs_bill_cdemo_sk, cs_bill_hdemo_sk,
        cs_bill_addr_sk, cs_promo_sk, cs_sold_date_sk
    FROM catalog_sales
    UNION ALL
    SELECT 'web', ws_net_paid, ws_quantity, ws_sold_time_sk, ws_item_sk,
        ws_bill_customer_sk, ws_bill_cdemo_sk, ws_bill_hdemo_sk,
        ws_bill_addr_sk, ws_promo_sk, ws_sold_date_sk
    FROM web_sales
), all_sales AS (
    SELECT r.*, cd.cd_gender AS gender,
        cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate,
        cd.cd_credit_rating, cd.cd_dep_count, cd.cd_dep_employed_count,
        cd.cd_dep_college_count,
        hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
        ib.ib_lower_bound,
        c.c_birth_month, c.c_birth_year, c.c_preferred_cust_flag,
        ca.ca_gmt_offset, ca.ca_location_type,
        i.i_current_price, i.i_wholesale_cost, i.i_category, i.i_size,
        i.i_units,
        d.d_year, d.d_moy, d.d_dom, d.d_dow, d.d_qoy,
        d.d_day_name, d.d_holiday, d.d_weekend, d.d_following_holiday,
        t.t_hour, t.t_minute, t.t_am_pm, t.t_shift, t.t_sub_shift,
        t.t_meal_time,
        p.p_promo_sk, p.p_channel_dmail, p.p_channel_email,
        p.p_channel_catalog, p.p_channel_tv, p.p_channel_radio,
        p.p_channel_press, p.p_channel_event, p.p_channel_demo,
        p.p_discount_active
    FROM raw_sales r
    JOIN customer_demographics cd ON cd.cd_demo_sk = r.cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = r.hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer c ON c.c_customer_sk = r.customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = r.addr_sk
    LEFT JOIN item i ON i.i_item_sk = r.item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = r.sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = r.time_sk
    LEFT JOIN promotion p ON p.p_promo_sk = r.promo_sk
    WHERE cd.cd_gender IN ('F', 'M') AND r.net_paid IS NOT NULL
)
"""

category_columns = [
    'i_category', 'i_size', 'cd_education_status', 'cd_marital_status',
    'cd_credit_rating', 'hd_buy_potential', 'd_day_name', 't_shift',
    't_sub_shift', 't_meal_time'
]

second_bins = [
    "channel = 'store'", "channel = 'catalog'", "channel = 'web'",
    "c_preferred_cust_flag = 'Y'", "ca_location_type = 'single family'",
    "d_weekend = 'Y'", "d_holiday = 'Y'", "d_following_holiday = 'Y'",
    "t_am_pm = 'AM'", "p_promo_sk IS NOT NULL", "p_discount_active = 'Y'",
    "p_channel_dmail = 'Y'", "p_channel_email = 'Y'",
    "p_channel_catalog = 'Y'", "p_channel_tv = 'Y'",
    "p_channel_radio = 'Y'", "p_channel_press = 'Y'",
    "p_channel_event = 'Y'", "p_channel_demo = 'Y'",
]

numeric_columns = [
    'quantity', 'cd_purchase_estimate', 'cd_dep_count',
    'cd_dep_employed_count', 'cd_dep_college_count', 'hd_dep_count',
    'hd_vehicle_count', 'ib_lower_bound', 'c_birth_month', 'c_birth_year',
    'ca_gmt_offset', 'i_current_price', 'i_wholesale_cost', 'd_year', 'd_moy',
    'd_dom', 'd_dow', 'd_qoy', 't_hour', 't_minute'
]
for column in numeric_columns:
    second_bins.append(f"{column} >= MEDIAN({column}) OVER ()")

template = """
WITH initially_binned AS (
    SELECT gender, net_paid,
        COALESCE(CAST({category_col} AS VARCHAR), '__NULL__') AS category_value,
        COALESCE(({second_bin}), FALSE) AS second_bin
    FROM all_sales
), base_agg AS (
    SELECT category_value, second_bin,
        SUM(net_paid) FILTER (WHERE gender = 'F') AS f_spend,
        SUM(net_paid) FILTER (WHERE gender = 'M') AS m_spend
    FROM initially_binned
    GROUP BY category_value, second_bin
), value_indexes AS (
    SELECT *, DENSE_RANK() OVER (ORDER BY category_value) - 1 AS value_index
    FROM base_agg
), meta AS (
    SELECT MAX(value_index) + 1 AS value_count FROM value_indexes
), masks AS (
    SELECT mask
    FROM meta, LATERAL RANGE(1, CAST(POWER(2, value_count) AS BIGINT)) AS r(mask)
    WHERE mask < CAST(POWER(2, value_count - 1) AS BIGINT)
), grouped AS (
    SELECT masks.mask,
        ((masks.mask >> value_indexes.value_index) & 1) AS category_bin,
        second_bin,
        SUM(COALESCE(f_spend, 0)) AS f_spend,
        SUM(COALESCE(m_spend, 0)) AS m_spend
    FROM value_indexes CROSS JOIN masks
    GROUP BY masks.mask, category_bin, second_bin
), dist AS (
    SELECT *,
        100.0 * f_spend / SUM(f_spend) OVER (PARTITION BY mask) AS f_pct,
        100.0 * m_spend / SUM(m_spend) OVER (PARTITION BY mask) AS m_pct
    FROM grouped
), scored AS (
    SELECT mask, AVG(ABS(f_pct - m_pct)) AS avg_diff
    FROM dist GROUP BY mask
)
SELECT ARG_MAX(mask, avg_diff) AS best_mask, MAX(avg_diff) AS avg_diff
FROM scored
"""

con.loop(
    template,
    prefix=prefix,
    category_col=category_columns,
    second_bin=second_bins,
    top_k=0.02,
    order_by=[('avg_diff', 'desc')],
)
