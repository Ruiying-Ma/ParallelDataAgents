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
        i.i_units, i.i_container,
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

bins = [
    "channel = 'store'", "channel = 'catalog'", "channel = 'web'",
    "cd_marital_status = 'M'", "cd_marital_status = 'S'",
    "cd_marital_status = 'D'", "cd_marital_status = 'W'",
    "cd_education_status = 'Primary'", "cd_education_status = 'Secondary'",
    "cd_education_status = 'College'", "cd_education_status = '2 yr Degree'",
    "cd_education_status = '4 yr Degree'",
    "cd_education_status = 'Advanced Degree'",
    "cd_credit_rating = 'Low Risk'", "cd_credit_rating = 'High Risk'",
    "cd_credit_rating = 'Good'", "cd_credit_rating = 'Unknown'",
    "hd_buy_potential = 'Unknown'", "hd_buy_potential = '>10000'",
    "hd_buy_potential = '0-500'", "hd_buy_potential = '501-1000'",
    "hd_buy_potential = '1001-5000'", "hd_buy_potential = '5001-10000'",
    "c_preferred_cust_flag = 'Y'",
    "ca_location_type = 'single family'", "ca_location_type = 'condo'",
    "ca_location_type = 'apartment'",
    "i_category = 'Women'", "i_category = 'Men'", "i_category = 'Jewelry'",
    "i_category = 'Shoes'", "i_category = 'Children'",
    "i_category = 'Electronics'", "i_category = 'Home'",
    "i_category = 'Sports'", "i_category = 'Books'", "i_category = 'Music'",
    "i_size = 'small'", "i_size = 'medium'", "i_size = 'large'",
    "i_units = 'Unknown'", "i_container = 'Unknown'",
    "d_weekend = 'Y'", "d_holiday = 'Y'", "d_following_holiday = 'Y'",
    "d_day_name = 'Monday'", "d_day_name = 'Tuesday'",
    "d_day_name = 'Wednesday'", "d_day_name = 'Thursday'",
    "d_day_name = 'Friday'", "d_day_name = 'Saturday'",
    "d_day_name = 'Sunday'", "t_am_pm = 'AM'", "t_shift = 'first'",
    "t_shift = 'second'", "t_shift = 'third'", "t_sub_shift = 'morning'",
    "t_sub_shift = 'afternoon'", "t_sub_shift = 'evening'",
    "p_promo_sk IS NOT NULL", "p_discount_active = 'Y'",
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
    bins.append(f"{column} >= MEDIAN({column}) OVER ()")

pairs = []
for left_index, left in enumerate(bins):
    for right in bins[left_index + 1:]:
        pairs.append(
            "struct_pack(bin1 := COALESCE((" + left + "), FALSE), "
            "bin2 := COALESCE((" + right + "), FALSE))"
        )

template = """
WITH binned AS (
    SELECT gender, net_paid, {pair} AS group_key
    FROM all_sales
), grouped AS (
    SELECT group_key,
        SUM(net_paid) FILTER (WHERE gender = 'F') AS f_spend,
        SUM(net_paid) FILTER (WHERE gender = 'M') AS m_spend
    FROM binned
    GROUP BY group_key
), dist AS (
    SELECT *,
        100.0 * f_spend / SUM(f_spend) OVER () AS f_pct,
        100.0 * m_spend / SUM(m_spend) OVER () AS m_pct
    FROM grouped
)
SELECT AVG(ABS(f_pct - m_pct)) AS avg_diff
FROM dist
"""

con.loop(
    template,
    prefix=prefix,
    pair=pairs,
    top_k=0.005,
    order_by=[("avg_diff", "desc")],
)
