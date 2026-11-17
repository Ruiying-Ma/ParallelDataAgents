import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=8)

prefix = r"""
WITH all_sales AS (
    SELECT cd.cd_gender AS gender, ss.ss_net_paid AS net_paid, 'store' AS sales_channel,
        ss.ss_quantity AS quantity, ss.ss_coupon_amt AS coupon_amt, ss.ss_ext_discount_amt AS discount_amt,
        cd.cd_marital_status AS marital_status, cd.cd_education_status AS education_status,
        cd.cd_purchase_estimate AS purchase_estimate, cd.cd_credit_rating AS credit_rating,
        cd.cd_dep_count AS customer_dep_count, cd.cd_dep_employed_count AS dep_employed_count,
        cd.cd_dep_college_count AS dep_college_count, hd.hd_buy_potential AS buy_potential,
        hd.hd_dep_count AS household_dep_count, hd.hd_vehicle_count AS vehicle_count,
        ib.ib_lower_bound AS income_lower_bound, c.c_preferred_cust_flag AS preferred_customer,
        c.c_birth_year AS birth_year, ca.ca_location_type AS location_type,
        i.i_current_price AS item_current_price, i.i_category AS item_category, i.i_class AS item_class,
        i.i_size AS item_size, i.i_color AS item_color, i.i_units AS item_units, i.i_container AS item_container,
        d.d_year AS sold_year, d.d_moy AS sold_month, d.d_dow AS sold_dow,
        d.d_holiday AS holiday, d.d_weekend AS weekend, t.t_hour AS sold_hour,
        t.t_am_pm AS am_pm, t.t_shift AS time_shift, t.t_meal_time AS meal_time,
        p.p_discount_active AS promo_discount_active, p.p_channel_email AS promo_email,
        p.p_channel_catalog AS promo_catalog, p.p_channel_tv AS promo_tv,
        p.p_channel_event AS promo_event, p.p_purpose AS promo_purpose
    FROM store_sales ss
    JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
    LEFT JOIN item i ON i.i_item_sk = ss.ss_item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = ss.ss_sold_time_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
    UNION ALL
    SELECT cd.cd_gender, cs.cs_net_paid, 'catalog', cs.cs_quantity, cs.cs_coupon_amt, cs.cs_ext_discount_amt,
        cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate, cd.cd_credit_rating,
        cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count, hd.hd_buy_potential,
        hd.hd_dep_count, hd.hd_vehicle_count, ib.ib_lower_bound, c.c_preferred_cust_flag, c.c_birth_year,
        ca.ca_location_type, i.i_current_price, i.i_category, i.i_class, i.i_size, i.i_color, i.i_units,
        i.i_container, d.d_year, d.d_moy, d.d_dow, d.d_holiday, d.d_weekend, t.t_hour, t.t_am_pm,
        t.t_shift, t.t_meal_time, p.p_discount_active, p.p_channel_email, p.p_channel_catalog,
        p.p_channel_tv, p.p_channel_event, p.p_purpose
    FROM catalog_sales cs
    JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer c ON c.c_customer_sk = cs.cs_bill_customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = cs.cs_bill_addr_sk
    LEFT JOIN item i ON i.i_item_sk = cs.cs_item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = cs.cs_sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = cs.cs_sold_time_sk
    LEFT JOIN promotion p ON p.p_promo_sk = cs.cs_promo_sk
    UNION ALL
    SELECT cd.cd_gender, ws.ws_net_paid, 'web', ws.ws_quantity, ws.ws_coupon_amt, ws.ws_ext_discount_amt,
        cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate, cd.cd_credit_rating,
        cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count, hd.hd_buy_potential,
        hd.hd_dep_count, hd.hd_vehicle_count, ib.ib_lower_bound, c.c_preferred_cust_flag, c.c_birth_year,
        ca.ca_location_type, i.i_current_price, i.i_category, i.i_class, i.i_size, i.i_color, i.i_units,
        i.i_container, d.d_year, d.d_moy, d.d_dow, d.d_holiday, d.d_weekend, t.t_hour, t.t_am_pm,
        t.t_shift, t.t_meal_time, p.p_discount_active, p.p_channel_email, p.p_channel_catalog,
        p.p_channel_tv, p.p_channel_event, p.p_purpose
    FROM web_sales ws
    JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ws.ws_bill_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer c ON c.c_customer_sk = ws.ws_bill_customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ws.ws_bill_addr_sk
    LEFT JOIN item i ON i.i_item_sk = ws.ws_item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = ws.ws_sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = ws.ws_sold_time_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ws.ws_promo_sk
)
"""

def equals(column, values):
    return [f"COALESCE({column} = '{value}', FALSE)" for value in values]

expressions = []
expressions += equals("marital_status", ["D", "M", "S", "U", "W"])
expressions += equals("education_status", ["2 yr Degree", "4 yr Degree", "Advanced Degree", "College", "Primary", "Secondary", "Unknown"])
expressions += equals("credit_rating", ["Good", "High Risk", "Low Risk", "Unknown"])
expressions += equals("buy_potential", ["0-500", "501-1000", "1001-5000", "5001-10000", ">10000", "Unknown"])
expressions += equals("location_type", ["apartment", "condo", "single family"])
expressions += equals("item_category", ["Books", "Children", "Electronics", "Home", "Jewelry", "Men", "Music", "Shoes", "Sports", "Women"])
expressions += equals("time_shift", ["first", "second", "third"])
expressions += equals("meal_time", ["breakfast", "dinner", "lunch"])

for column in [
    "quantity", "coupon_amt", "discount_amt", "purchase_estimate", "customer_dep_count",
    "dep_employed_count", "dep_college_count", "household_dep_count", "vehicle_count",
    "income_lower_bound", "birth_year", "item_current_price", "sold_year", "sold_month",
    "sold_dow", "sold_hour",
]:
    expressions.append(
        f"COALESCE({column} >= (SELECT quantile_cont({column}, 0.5) FROM all_sales WHERE {column} IS NOT NULL), FALSE)"
    )

expressions += [
    "sales_channel = 'store'", "sales_channel = 'catalog'", "sales_channel = 'web'",
    "preferred_customer = 'Y'", "weekend = 'Y'", "holiday = 'Y'", "am_pm = 'PM'",
    "promo_discount_active = 'Y'", "promo_email = 'Y'", "promo_catalog = 'Y'",
    "promo_tv = 'Y'", "promo_event = 'Y'", "coupon_amt > 0", "discount_amt > 0",
    "COALESCE(education_status IN ('2 yr Degree', '4 yr Degree', 'Advanced Degree', 'College'), FALSE)",
    "COALESCE(credit_rating IN ('Good', 'Low Risk'), FALSE)",
    "COALESCE(marital_status IN ('M', 'W'), FALSE)",
    "COALESCE(item_category IN ('Children', 'Jewelry', 'Men', 'Shoes', 'Women'), FALSE)",
]

template = r"""
WITH grouped AS (
    SELECT CAST(({expr1}) AS INTEGER) AS grp1,
           CAST(({expr2}) AS INTEGER) AS grp2,
           gender, net_paid
    FROM all_sales WHERE gender IN ('F', 'M') AND net_paid IS NOT NULL
), totals AS (
    SELECT SUM(net_paid) FILTER (WHERE gender = 'F') AS f_total,
           SUM(net_paid) FILTER (WHERE gender = 'M') AS m_total FROM grouped
), dist AS (
    SELECT grp1, grp2,
        100.0 * SUM(net_paid) FILTER (WHERE gender = 'F') / MAX(f_total) AS f_pct,
        100.0 * SUM(net_paid) FILTER (WHERE gender = 'M') / MAX(m_total) AS m_pct
    FROM grouped CROSS JOIN totals GROUP BY grp1, grp2
)
SELECT AVG(ABS(f_pct - m_pct)) AS avg_diff FROM dist
"""

con.loop(
    template,
    prefix=prefix,
    expr1=expressions,
    expr2=expressions,
    where=lambda expr1, expr2: expr1 != expr2,
    distinct=True,
    top_k=0.006,
    order_by=[("avg_diff", "desc")],
)
