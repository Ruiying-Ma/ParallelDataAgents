import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="8GB", threads=6)

prefix = """
WITH all_sales AS (
 SELECT cd.cd_gender gender, ss.ss_net_paid net_paid, 'store' channel,
        ss.ss_quantity quantity, ss.ss_sales_price sales_price, ss.ss_list_price list_price,
        ss.ss_ext_discount_amt discount_amt, ss.ss_coupon_amt coupon_amt, ss.ss_net_profit net_profit,
        i.i_category, i.i_current_price, i.i_wholesale_cost, i.i_size, i.i_color, i.i_units,
        d.d_year, d.d_moy, d.d_day_name, d.d_weekend, d.d_holiday,
        t.t_am_pm, t.t_shift, t.t_sub_shift, t.t_meal_time,
        c.c_preferred_cust_flag, c.c_birth_year, c.c_birth_month, c.c_birth_country,
        ca.ca_gmt_offset, ca.ca_location_type,
        cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate, cd.cd_credit_rating,
        cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
        hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
        ib.ib_lower_bound,
        NULL::VARCHAR sm_type, NULL::VARCHAR sm_code, NULL::INTEGER warehouse_sq_ft
 FROM store_sales ss
 JOIN customer_demographics cd ON cd.cd_demo_sk=ss.ss_cdemo_sk
 JOIN household_demographics hd ON hd.hd_demo_sk=ss.ss_hdemo_sk
 LEFT JOIN income_band ib ON ib.ib_income_band_sk=hd.hd_income_band_sk
 JOIN customer c ON c.c_customer_sk=ss.ss_customer_sk
 JOIN customer_address ca ON ca.ca_address_sk=ss.ss_addr_sk
 JOIN item i ON i.i_item_sk=ss.ss_item_sk
 JOIN date_dim d ON d.d_date_sk=ss.ss_sold_date_sk
 JOIN time_dim t ON t.t_time_sk=ss.ss_sold_time_sk
 WHERE cd.cd_gender IN ('F','M') AND ss.ss_net_paid IS NOT NULL
 UNION ALL
 SELECT cd.cd_gender, cs.cs_net_paid, 'catalog',
        cs.cs_quantity, cs.cs_sales_price, cs.cs_list_price, cs.cs_ext_discount_amt, cs.cs_coupon_amt, cs.cs_net_profit,
        i.i_category, i.i_current_price, i.i_wholesale_cost, i.i_size, i.i_color, i.i_units,
        d.d_year, d.d_moy, d.d_day_name, d.d_weekend, d.d_holiday,
        t.t_am_pm, t.t_shift, t.t_sub_shift, t.t_meal_time,
        c.c_preferred_cust_flag, c.c_birth_year, c.c_birth_month, c.c_birth_country,
        ca.ca_gmt_offset, ca.ca_location_type,
        cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate, cd.cd_credit_rating,
        cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
        hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
        ib.ib_lower_bound, sm.sm_type, sm.sm_code, w.w_warehouse_sq_ft
 FROM catalog_sales cs
 JOIN customer_demographics cd ON cd.cd_demo_sk=cs.cs_bill_cdemo_sk
 JOIN household_demographics hd ON hd.hd_demo_sk=cs.cs_bill_hdemo_sk
 LEFT JOIN income_band ib ON ib.ib_income_band_sk=hd.hd_income_band_sk
 JOIN customer c ON c.c_customer_sk=cs.cs_bill_customer_sk
 JOIN customer_address ca ON ca.ca_address_sk=cs.cs_bill_addr_sk
 JOIN item i ON i.i_item_sk=cs.cs_item_sk
 JOIN date_dim d ON d.d_date_sk=cs.cs_sold_date_sk
 JOIN time_dim t ON t.t_time_sk=cs.cs_sold_time_sk
 LEFT JOIN ship_mode sm ON sm.sm_ship_mode_sk=cs.cs_ship_mode_sk
 LEFT JOIN warehouse w ON w.w_warehouse_sk=cs.cs_warehouse_sk
 WHERE cd.cd_gender IN ('F','M') AND cs.cs_net_paid IS NOT NULL
 UNION ALL
 SELECT cd.cd_gender, ws.ws_net_paid, 'web',
        ws.ws_quantity, ws.ws_sales_price, ws.ws_list_price, ws.ws_ext_discount_amt, ws.ws_coupon_amt, ws.ws_net_profit,
        i.i_category, i.i_current_price, i.i_wholesale_cost, i.i_size, i.i_color, i.i_units,
        d.d_year, d.d_moy, d.d_day_name, d.d_weekend, d.d_holiday,
        t.t_am_pm, t.t_shift, t.t_sub_shift, t.t_meal_time,
        c.c_preferred_cust_flag, c.c_birth_year, c.c_birth_month, c.c_birth_country,
        ca.ca_gmt_offset, ca.ca_location_type,
        cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate, cd.cd_credit_rating,
        cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
        hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
        ib.ib_lower_bound, sm.sm_type, sm.sm_code, w.w_warehouse_sq_ft
 FROM web_sales ws
 JOIN customer_demographics cd ON cd.cd_demo_sk=ws.ws_bill_cdemo_sk
 JOIN household_demographics hd ON hd.hd_demo_sk=ws.ws_bill_hdemo_sk
 LEFT JOIN income_band ib ON ib.ib_income_band_sk=hd.hd_income_band_sk
 JOIN customer c ON c.c_customer_sk=ws.ws_bill_customer_sk
 JOIN customer_address ca ON ca.ca_address_sk=ws.ws_bill_addr_sk
 JOIN item i ON i.i_item_sk=ws.ws_item_sk
 JOIN date_dim d ON d.d_date_sk=ws.ws_sold_date_sk
 JOIN time_dim t ON t.t_time_sk=ws.ws_sold_time_sk
 LEFT JOIN ship_mode sm ON sm.sm_ship_mode_sk=ws.ws_ship_mode_sk
 LEFT JOIN warehouse w ON w.w_warehouse_sk=ws.ws_warehouse_sk
 WHERE cd.cd_gender IN ('F','M') AND ws.ws_net_paid IS NOT NULL
)
"""

candidates = [
    ("channel", "CASE WHEN channel='store' THEN 1 ELSE 0 END"),
    (
        "i_category",
        "CASE WHEN i_category IN ('Men','Women','Children') THEN 1 ELSE 0 END",
    ),
    ("i_current_price", "CASE WHEN i_current_price>=4.18 THEN 1 ELSE 0 END"),
    ("i_wholesale_cost", "CASE WHEN i_wholesale_cost>=2.36 THEN 1 ELSE 0 END"),
    ("i_size", "CASE WHEN i_size IN ('large','extra large') THEN 1 ELSE 0 END"),
    (
        "i_color",
        "CASE WHEN i_color IN ('black','white','grey','brown','navy','beige') THEN 1 ELSE 0 END",
    ),
    (
        "i_units",
        "CASE WHEN i_units IN ('Each','Box','Case','Carton') THEN 1 ELSE 0 END",
    ),
    ("d_year", "CASE WHEN d_year>=2000 THEN 1 ELSE 0 END"),
    ("d_moy", "CASE WHEN d_moy>=7 THEN 1 ELSE 0 END"),
    (
        "d_day_name",
        "CASE WHEN d_day_name IN ('Friday','Saturday','Sunday') THEN 1 ELSE 0 END",
    ),
    ("d_weekend", "CASE WHEN d_weekend='Y' THEN 1 ELSE 0 END"),
    ("d_holiday", "CASE WHEN d_holiday='Y' THEN 1 ELSE 0 END"),
    ("t_am_pm", "CASE WHEN t_am_pm='PM' THEN 1 ELSE 0 END"),
    ("t_shift", "CASE WHEN t_shift IN ('second','third') THEN 1 ELSE 0 END"),
    ("t_sub_shift", "CASE WHEN t_sub_shift IN ('evening','night') THEN 1 ELSE 0 END"),
    ("t_meal_time", "CASE WHEN t_meal_time IN ('dinner','') THEN 1 ELSE 0 END"),
    ("c_preferred_cust_flag", "CASE WHEN c_preferred_cust_flag='Y' THEN 1 ELSE 0 END"),
    ("c_birth_year", "CASE WHEN c_birth_year>=1958 THEN 1 ELSE 0 END"),
    ("c_birth_month", "CASE WHEN c_birth_month>=7 THEN 1 ELSE 0 END"),
    ("c_birth_country", "CASE WHEN c_birth_country='UNITED STATES' THEN 1 ELSE 0 END"),
    ("ca_gmt_offset", "CASE WHEN ca_gmt_offset>=-6 THEN 1 ELSE 0 END"),
    (
        "ca_location_type",
        "CASE WHEN ca_location_type='single family' THEN 1 ELSE 0 END",
    ),
    ("cd_marital_status", "CASE WHEN cd_marital_status='M' THEN 1 ELSE 0 END"),
    (
        "cd_education_status",
        "CASE WHEN cd_education_status IN ('2 yr Degree','4 yr Degree','Advanced Degree') THEN 1 ELSE 0 END",
    ),
    ("cd_purchase_estimate", "CASE WHEN cd_purchase_estimate>=5500 THEN 1 ELSE 0 END"),
    (
        "cd_credit_rating",
        "CASE WHEN cd_credit_rating IN ('High Risk','Unknown') THEN 1 ELSE 0 END",
    ),
    ("cd_dep_count", "CASE WHEN cd_dep_count>=3 THEN 1 ELSE 0 END"),
    ("cd_dep_employed_count", "CASE WHEN cd_dep_employed_count>=3 THEN 1 ELSE 0 END"),
    ("cd_dep_college_count", "CASE WHEN cd_dep_college_count>=3 THEN 1 ELSE 0 END"),
    (
        "hd_buy_potential",
        "CASE WHEN hd_buy_potential IN ('5001-10000','>10000') THEN 1 ELSE 0 END",
    ),
    ("hd_dep_count", "CASE WHEN hd_dep_count>=5 THEN 1 ELSE 0 END"),
    ("hd_vehicle_count", "CASE WHEN hd_vehicle_count>=1 THEN 1 ELSE 0 END"),
    ("ib_lower_bound", "CASE WHEN ib_lower_bound>=95001 THEN 1 ELSE 0 END"),
    ("quantity", "CASE WHEN quantity>=51 THEN 1 ELSE 0 END"),
    ("sales_price", "CASE WHEN sales_price>=32.77 THEN 1 ELSE 0 END"),
    ("list_price", "CASE WHEN list_price>=84.88 THEN 1 ELSE 0 END"),
    ("discount_amt", "CASE WHEN discount_amt>=558.24 THEN 1 ELSE 0 END"),
    ("coupon_amt", "CASE WHEN coupon_amt>0 THEN 1 ELSE 0 END"),
    ("net_profit", "CASE WHEN net_profit>0 THEN 1 ELSE 0 END"),
    (
        "sm_type",
        "CASE WHEN sm_type IN ('EXPRESS','NEXT DAY','OVERNIGHT') THEN 1 ELSE 0 END",
    ),
    ("sm_code", "CASE WHEN sm_code='AIR' THEN 1 ELSE 0 END"),
    ("warehouse_sq_ft", "CASE WHEN warehouse_sq_ft>=641854.5 THEN 1 ELSE 0 END"),
]

values = [expr for _, expr in candidates]
source = {expr: name for name, expr in candidates}
rank = {expr: index for index, expr in enumerate(values)}

con.loop(
    """
 WITH dist0 AS (
   SELECT {a} a, {b} b, {c} c,
          SUM(net_paid) FILTER (WHERE gender='F') f_paid,
          SUM(net_paid) FILTER (WHERE gender='M') m_paid
   FROM all_sales GROUP BY a,b,c
 ), dist AS (
   SELECT *, 100.0*f_paid/SUM(f_paid) OVER() f_pct,
             100.0*m_paid/SUM(m_paid) OVER() m_pct
   FROM dist0
 )
 SELECT AVG(ABS(f_pct-m_pct)) avg_diff,
        MIN(ABS(f_pct-m_pct)) min_diff,
        MAX(ABS(f_pct-m_pct)) max_diff,
        COUNT(*) group_count
 FROM dist
 """,
    prefix=prefix,
    a=values,
    b=values,
    c=values,
    where=lambda a, b, c: rank[a] < rank[b] < rank[c]
    and len({source[a], source[b], source[c]}) == 3,
    top_k=0.015,
    order_by=[("avg_diff", "desc"), ("min_diff", "desc")],
)
