import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='8GB', threads=8)

prefix = r"""
WITH all_sales AS (
    SELECT cd.cd_gender AS gender, ss.ss_net_paid AS net_paid,
           'store' AS sales_channel,
           ss.ss_quantity AS quantity, ss.ss_sales_price AS sales_price,
           ss.ss_list_price AS list_price, ss.ss_ext_discount_amt AS discount_amt,
           ss.ss_coupon_amt AS coupon_amt,
           c.c_preferred_cust_flag, c.c_birth_year,
           cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate,
           cd.cd_credit_rating, cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
           hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
           ib.ib_lower_bound AS income_lower,
           ca.ca_gmt_offset, ca.ca_location_type,
           i.i_current_price, i.i_category, i.i_class, i.i_size,
           d.d_year, d.d_moy, d.d_dow, d.d_dom, d.d_holiday, d.d_weekend,
           t.t_hour,
           p.p_cost AS promo_cost, p.p_response_target, p.p_discount_active,
           p.p_channel_email, p.p_channel_catalog, p.p_channel_tv, p.p_channel_event
    FROM store_sales ss
    JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    LEFT JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
    LEFT JOIN item i ON i.i_item_sk = ss.ss_item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = ss.ss_sold_time_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
    UNION ALL
    SELECT cd.cd_gender, cs.cs_net_paid, 'catalog',
           cs.cs_quantity, cs.cs_sales_price, cs.cs_list_price, cs.cs_ext_discount_amt,
           cs.cs_coupon_amt,
           c.c_preferred_cust_flag, c.c_birth_year,
           cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate,
           cd.cd_credit_rating, cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
           hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
           ib.ib_lower_bound,
           ca.ca_gmt_offset, ca.ca_location_type,
           i.i_current_price, i.i_category, i.i_class, i.i_size,
           d.d_year, d.d_moy, d.d_dow, d.d_dom, d.d_holiday, d.d_weekend,
           t.t_hour,
           p.p_cost, p.p_response_target, p.p_discount_active,
           p.p_channel_email, p.p_channel_catalog, p.p_channel_tv, p.p_channel_event
    FROM catalog_sales cs
    JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
    LEFT JOIN customer c ON c.c_customer_sk = cs.cs_bill_customer_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = cs.cs_bill_addr_sk
    LEFT JOIN item i ON i.i_item_sk = cs.cs_item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = cs.cs_sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = cs.cs_sold_time_sk
    LEFT JOIN promotion p ON p.p_promo_sk = cs.cs_promo_sk
    UNION ALL
    SELECT cd.cd_gender, ws.ws_net_paid, 'web',
           ws.ws_quantity, ws.ws_sales_price, ws.ws_list_price, ws.ws_ext_discount_amt,
           ws.ws_coupon_amt,
           c.c_preferred_cust_flag, c.c_birth_year,
           cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate,
           cd.cd_credit_rating, cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
           hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
           ib.ib_lower_bound,
           ca.ca_gmt_offset, ca.ca_location_type,
           i.i_current_price, i.i_category, i.i_class, i.i_size,
           d.d_year, d.d_moy, d.d_dow, d.d_dom, d.d_holiday, d.d_weekend,
           t.t_hour,
           p.p_cost, p.p_response_target, p.p_discount_active,
           p.p_channel_email, p.p_channel_catalog, p.p_channel_tv, p.p_channel_event
    FROM web_sales ws
    JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
    LEFT JOIN customer c ON c.c_customer_sk = ws.ws_bill_customer_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ws.ws_bill_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ws.ws_bill_addr_sk
    LEFT JOIN item i ON i.i_item_sk = ws.ws_item_sk
    LEFT JOIN date_dim d ON d.d_date_sk = ws.ws_sold_date_sk
    LEFT JOIN time_dim t ON t.t_time_sk = ws.ws_sold_time_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ws.ws_promo_sk
), stats AS (
    SELECT median(quantity) q_med, median(sales_price) sp_med, median(list_price) lp_med,
           median(discount_amt) disc_med, median(coupon_amt) coupon_med,
           median(c_birth_year) birth_med, median(cd_purchase_estimate) purchase_med,
           median(income_lower) income_med, median(hd_vehicle_count) vehicle_med,
           median(i_current_price) item_price_med, median(d_year) year_med,
           median(t_hour) hour_med, median(promo_cost) promo_cost_med,
           median(p_response_target) response_med
    FROM all_sales
), name AS (
    SELECT a.*, s.* FROM all_sales a CROSS JOIN stats s
)
"""

candidates = [
    "sales_channel = 'store'", "sales_channel = 'web'",
    "quantity > q_med", "sales_price > sp_med", "list_price > lp_med",
    "discount_amt > disc_med", "coupon_amt > 0", "coupon_amt > coupon_med",
    "c_preferred_cust_flag = 'Y'", "c_birth_year > birth_med",
    "cd_marital_status IN ('M','W')", "cd_marital_status = 'S'",
    "cd_education_status IN ('College','4 yr Degree','Advanced Degree')",
    "cd_education_status IN ('4 yr Degree','Advanced Degree')",
    "cd_purchase_estimate > purchase_med",
    "cd_credit_rating IN ('High Risk','Unknown')", "cd_credit_rating = 'Excellent'",
    "cd_dep_count > 0", "cd_dep_count >= 2", "cd_dep_employed_count > 0", "cd_dep_college_count > 0",
    "hd_buy_potential = 'Unknown'", "hd_buy_potential IN ('5001-10000','10001+')",
    "hd_dep_count > 0", "hd_vehicle_count > vehicle_med", "income_lower > income_med",
    "ca_gmt_offset < -6", "ca_location_type = 'Urban'", "ca_location_type = 'Suburban'",
    "i_current_price > item_price_med",
    "i_category IN ('Women','Jewelry','Shoes')", "i_category IN ('Men','Sports','Automotive')",
    "i_category = 'Women'", "i_category = 'Men'", "i_category = 'Home'", "i_category = 'Electronics'",
    "i_size IN ('small','petite','extra small')", "i_size IN ('large','extra large')",
    "d_year > year_med", "d_moy IN (11,12)", "d_moy IN (6,7,8)", "d_dow IN (0,6)",
    "d_dom <= 15", "d_holiday = 'Y'", "d_weekend = 'Y'", "t_hour >= 18", "t_hour > hour_med",
    "promo_cost > promo_cost_med", "p_response_target > response_med", "p_discount_active = 'Y'",
    "p_channel_email = 'Y'", "p_channel_catalog = 'Y'", "p_channel_tv = 'Y'", "p_channel_event = 'Y'"
]

template = r"""
WITH dist AS (
    SELECT CAST(({candidate}) AS INTEGER) AS grp,
           100.0 * SUM(net_paid) FILTER (WHERE gender='F') / SUM(SUM(net_paid) FILTER (WHERE gender='F')) OVER () AS f_pct,
           100.0 * SUM(net_paid) FILTER (WHERE gender='M') / SUM(SUM(net_paid) FILTER (WHERE gender='M')) OVER () AS m_pct
    FROM name
    WHERE gender IN ('F','M') AND net_paid IS NOT NULL
    GROUP BY grp
), diffs AS (
    SELECT ABS(f_pct-m_pct) diff FROM dist
)
SELECT AVG(diff) AS avg_diff FROM diffs
"""

con.loop(template, prefix=prefix, candidate=candidates,
         top_k=0.25, order_by=[('avg_diff','desc')])
