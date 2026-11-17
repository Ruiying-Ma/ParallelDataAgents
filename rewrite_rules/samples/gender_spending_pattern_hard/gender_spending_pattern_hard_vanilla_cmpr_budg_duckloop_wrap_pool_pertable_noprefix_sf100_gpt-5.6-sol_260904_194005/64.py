import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)

customer = [
    "cd_marital_status = 'M'",
    "cd_marital_status = 'W'",
    "cd_education_status IN ('4 yr Degree', 'Advanced Degree')",
    "cd_education_status = 'College'",
    "cd_credit_rating IN ('Excellent', 'Good')",
    "cd_credit_rating = 'Unknown'",
    "cd_purchase_estimate >= 5000",
    "cd_dep_employed_count = 2",
    "cd_dep_college_count > 0",
    "hd_buy_potential IN ('5001-10000', '>10000')",
    "hd_vehicle_count >= 2",
    "c_preferred_cust_flag = 'Y'",
]
shopping = [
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
    "i_category = 'Books'",
    "i_class = 'pants'",
]
context = [
    "channel = 'store'",
    "channel = 'web'",
    "d_weekend = 'Y'",
    "d_day_name = 'Tuesday'",
    "d_qoy >= 3",
    "t_hour >= 12",
    "t_meal_time = 'dinner'",
    "ship_mode_type = 'EXPRESS'",
    "ship_code = 'AIR'",
    "ca_location_type = 'single family'",
    "ca_state = 'WI'",
    "page_type = 'quarterly'",
]

con.loop(
    """
    WITH all_sales AS (
        SELECT ss.ss_net_paid AS net_paid, cd.cd_gender AS gender, 'store' AS channel,
               ss.ss_quantity AS quantity, ss.ss_wholesale_cost AS wholesale_cost,
               ss.ss_list_price AS list_price, ss.ss_sales_price AS sales_price,
               ss.ss_ext_discount_amt AS ext_discount_amt, ss.ss_coupon_amt AS coupon_amt,
               ss.ss_ext_tax AS ext_tax, i.i_current_price, i.i_category, i.i_class,
               d.d_weekend, d.d_day_name, d.d_qoy, t.t_hour, t.t_meal_time,
               NULL::VARCHAR AS ship_mode_type, NULL::VARCHAR AS ship_code,
               ca.ca_location_type, ca.ca_state, NULL::VARCHAR AS page_type,
               cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
               cd.cd_purchase_estimate, cd.cd_dep_employed_count, cd.cd_dep_college_count,
               hd.hd_buy_potential, hd.hd_vehicle_count, c.c_preferred_cust_flag
        FROM store_sales ss
        JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
        JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
        JOIN item i ON i.i_item_sk = ss.ss_item_sk
        JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
        JOIN time_dim t ON t.t_time_sk = ss.ss_sold_time_sk
        LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
        WHERE ss.ss_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT cs.cs_net_paid, cd.cd_gender, 'catalog', cs.cs_quantity,
               cs.cs_wholesale_cost, cs.cs_list_price, cs.cs_sales_price,
               cs.cs_ext_discount_amt, cs.cs_coupon_amt, cs.cs_ext_tax,
               i.i_current_price, i.i_category, i.i_class,
               d.d_weekend, d.d_day_name, d.d_qoy, t.t_hour, t.t_meal_time,
               sm.sm_type, sm.sm_code, ca.ca_location_type, ca.ca_state, cp.cp_type,
               cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
               cd.cd_purchase_estimate, cd.cd_dep_employed_count, cd.cd_dep_college_count,
               hd.hd_buy_potential, hd.hd_vehicle_count, c.c_preferred_cust_flag
        FROM catalog_sales cs
        JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
        JOIN customer c ON c.c_customer_sk = cs.cs_bill_customer_sk
        JOIN item i ON i.i_item_sk = cs.cs_item_sk
        JOIN date_dim d ON d.d_date_sk = cs.cs_sold_date_sk
        JOIN time_dim t ON t.t_time_sk = cs.cs_sold_time_sk
        LEFT JOIN ship_mode sm ON sm.sm_ship_mode_sk = cs.cs_ship_mode_sk
        LEFT JOIN customer_address ca ON ca.ca_address_sk = cs.cs_bill_addr_sk
        LEFT JOIN catalog_page cp ON cp.cp_catalog_page_sk = cs.cs_catalog_page_sk
        WHERE cs.cs_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT ws.ws_net_paid, cd.cd_gender, 'web', ws.ws_quantity,
               ws.ws_wholesale_cost, ws.ws_list_price, ws.ws_sales_price,
               ws.ws_ext_discount_amt, ws.ws_coupon_amt, ws.ws_ext_tax,
               i.i_current_price, i.i_category, i.i_class,
               d.d_weekend, d.d_day_name, d.d_qoy, t.t_hour, t.t_meal_time,
               sm.sm_type, sm.sm_code, ca.ca_location_type, ca.ca_state, wp.wp_type,
               cd.cd_marital_status, cd.cd_education_status, cd.cd_credit_rating,
               cd.cd_purchase_estimate, cd.cd_dep_employed_count, cd.cd_dep_college_count,
               hd.hd_buy_potential, hd.hd_vehicle_count, c.c_preferred_cust_flag
        FROM web_sales ws
        JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
        JOIN household_demographics hd ON hd.hd_demo_sk = ws.ws_bill_hdemo_sk
        JOIN customer c ON c.c_customer_sk = ws.ws_bill_customer_sk
        JOIN item i ON i.i_item_sk = ws.ws_item_sk
        JOIN date_dim d ON d.d_date_sk = ws.ws_sold_date_sk
        JOIN time_dim t ON t.t_time_sk = ws.ws_sold_time_sk
        LEFT JOIN ship_mode sm ON sm.sm_ship_mode_sk = ws.ws_ship_mode_sk
        LEFT JOIN customer_address ca ON ca.ca_address_sk = ws.ws_bill_addr_sk
        LEFT JOIN web_page wp ON wp.wp_web_page_sk = ws.ws_web_page_sk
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
    a=customer,
    b=shopping,
    c=context,
    top_k=0.003,
    order_by=[("avg_diff", "desc")],
)
