import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="7GB", threads=6)
prefix = """
WITH raw AS (
    SELECT cd.cd_gender AS gender, ss.ss_net_paid AS net_paid,
           'store' AS sales_channel,
           ss.ss_quantity AS quantity, ss.ss_sales_price AS sales_price,
           ss.ss_list_price AS list_price, ss.ss_wholesale_cost AS wholesale_cost,
           ss.ss_ext_discount_amt AS discount_amt, ss.ss_coupon_amt AS coupon_amt,
           ss.ss_ext_tax AS tax_amt,
           i.i_current_price, i.i_wholesale_cost, i.i_category, i.i_class,
           i.i_color, i.i_size, i.i_units, i.i_container,
           d.d_moy, d.d_dow, d.d_holiday, d.d_weekend,
           t.t_hour, t.t_shift, t.t_meal_time,
           cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate,
           cd.cd_credit_rating, cd.cd_dep_count, cd.cd_dep_employed_count,
           cd.cd_dep_college_count, hd.hd_buy_potential, hd.hd_dep_count,
           hd.hd_vehicle_count, c.c_preferred_cust_flag, c.c_birth_year,
           ca.ca_location_type, ca.ca_gmt_offset
    FROM store_sales ss
    JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    JOIN item i ON i.i_item_sk = ss.ss_item_sk
    JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    JOIN time_dim t ON t.t_time_sk = ss.ss_sold_time_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
    LEFT JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
    UNION ALL
    SELECT cd.cd_gender, cs.cs_net_paid, 'catalog', cs.cs_quantity, cs.cs_sales_price,
           cs.cs_list_price, cs.cs_wholesale_cost, cs.cs_ext_discount_amt,
           cs.cs_coupon_amt, cs.cs_ext_tax, i.i_current_price, i.i_wholesale_cost,
           i.i_category, i.i_class, i.i_color, i.i_size, i.i_units, i.i_container,
           d.d_moy, d.d_dow, d.d_holiday, d.d_weekend, t.t_hour, t.t_shift,
           t.t_meal_time, cd.cd_marital_status, cd.cd_education_status,
           cd.cd_purchase_estimate, cd.cd_credit_rating, cd.cd_dep_count,
           cd.cd_dep_employed_count, cd.cd_dep_college_count, hd.hd_buy_potential,
           hd.hd_dep_count, hd.hd_vehicle_count, c.c_preferred_cust_flag,
           c.c_birth_year, ca.ca_location_type, ca.ca_gmt_offset
    FROM catalog_sales cs
    JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
    JOIN item i ON i.i_item_sk = cs.cs_item_sk
    JOIN date_dim d ON d.d_date_sk = cs.cs_sold_date_sk
    JOIN time_dim t ON t.t_time_sk = cs.cs_sold_time_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
    LEFT JOIN customer c ON c.c_customer_sk = cs.cs_bill_customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = cs.cs_bill_addr_sk
    UNION ALL
    SELECT cd.cd_gender, ws.ws_net_paid, 'web', ws.ws_quantity, ws.ws_sales_price,
           ws.ws_list_price, ws.ws_wholesale_cost, ws.ws_ext_discount_amt,
           ws.ws_coupon_amt, ws.ws_ext_tax, i.i_current_price, i.i_wholesale_cost,
           i.i_category, i.i_class, i.i_color, i.i_size, i.i_units, i.i_container,
           d.d_moy, d.d_dow, d.d_holiday, d.d_weekend, t.t_hour, t.t_shift,
           t.t_meal_time, cd.cd_marital_status, cd.cd_education_status,
           cd.cd_purchase_estimate, cd.cd_credit_rating, cd.cd_dep_count,
           cd.cd_dep_employed_count, cd.cd_dep_college_count, hd.hd_buy_potential,
           hd.hd_dep_count, hd.hd_vehicle_count, c.c_preferred_cust_flag,
           c.c_birth_year, ca.ca_location_type, ca.ca_gmt_offset
    FROM web_sales ws
    JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
    JOIN item i ON i.i_item_sk = ws.ws_item_sk
    JOIN date_dim d ON d.d_date_sk = ws.ws_sold_date_sk
    JOIN time_dim t ON t.t_time_sk = ws.ws_sold_time_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ws.ws_bill_hdemo_sk
    LEFT JOIN customer c ON c.c_customer_sk = ws.ws_bill_customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ws.ws_bill_addr_sk
), stats AS (
    SELECT
      approx_quantile(quantity, [0.25,0.5,0.75]) q_quantity,
      approx_quantile(sales_price, [0.25,0.5,0.75]) q_sales_price,
      approx_quantile(list_price, [0.25,0.5,0.75]) q_list_price,
      approx_quantile(wholesale_cost, [0.25,0.5,0.75]) q_wholesale_cost,
      approx_quantile(discount_amt, [0.25,0.5,0.75]) q_discount_amt,
      approx_quantile(coupon_amt, [0.25,0.5,0.75]) q_coupon_amt,
      approx_quantile(tax_amt, [0.25,0.5,0.75]) q_tax_amt,
      approx_quantile(i_current_price, [0.25,0.5,0.75]) q_item_price,
      approx_quantile(c_birth_year, [0.25,0.5,0.75]) q_birth_year,
      approx_quantile(cd_purchase_estimate, [0.25,0.5,0.75]) q_purchase_estimate,
      approx_quantile(ca_gmt_offset, [0.25,0.5,0.75]) q_gmt
    FROM raw
), all_sales AS (SELECT raw.*, stats.* FROM raw CROSS JOIN stats)
"""

exprs = [
    "CASE WHEN sales_channel = 'store' THEN 1 ELSE 0 END",
    "CASE WHEN sales_channel = 'catalog' THEN 1 ELSE 0 END",
    "CASE WHEN sales_channel = 'web' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Women' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Men' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Jewelry' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Shoes' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Electronics' THEN 1 ELSE 0 END",
    "CASE WHEN i_category = 'Sports' THEN 1 ELSE 0 END",
    "CASE WHEN i_category IN ('Women','Jewelry','Shoes') THEN 1 ELSE 0 END",
    "CASE WHEN i_category IN ('Men','Sports','Electronics') THEN 1 ELSE 0 END",
    "CASE WHEN i_class IN ('dresses','maternity','womens','womens watch','swimwear') THEN 1 ELSE 0 END",
    "CASE WHEN i_class IN ('mens','mens watch','athletic','football','baseball') THEN 1 ELSE 0 END",
    "CASE WHEN i_size IN ('petite','small') THEN 1 ELSE 0 END",
    "CASE WHEN i_size IN ('large','extra large') THEN 1 ELSE 0 END",
    "CASE WHEN i_color IN ('pink','rose','coral','plum','purple') THEN 1 ELSE 0 END",
    "CASE WHEN i_color IN ('blue','navy','steel','royal','black') THEN 1 ELSE 0 END",
    "CASE WHEN d_weekend = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN d_holiday = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN d_moy IN (11,12) THEN 1 ELSE 0 END",
    "CASE WHEN d_moy IN (6,7,8) THEN 1 ELSE 0 END",
    "CASE WHEN d_dow IN (0,6) THEN 1 ELSE 0 END",
    "CASE WHEN t_hour < 12 THEN 1 ELSE 0 END",
    "CASE WHEN t_hour >= 17 THEN 1 ELSE 0 END",
    "CASE WHEN t_shift = 'first' THEN 1 ELSE 0 END",
    "CASE WHEN t_shift = 'third' THEN 1 ELSE 0 END",
    "CASE WHEN t_meal_time = 'breakfast' THEN 1 ELSE 0 END",
    "CASE WHEN t_meal_time = 'dinner' THEN 1 ELSE 0 END",
    "CASE WHEN quantity <= q_quantity[1] THEN 1 ELSE 0 END",
    "CASE WHEN quantity <= q_quantity[2] THEN 1 ELSE 0 END",
    "CASE WHEN quantity <= q_quantity[3] THEN 1 ELSE 0 END",
    "CASE WHEN sales_price <= q_sales_price[1] THEN 1 ELSE 0 END",
    "CASE WHEN sales_price <= q_sales_price[2] THEN 1 ELSE 0 END",
    "CASE WHEN sales_price <= q_sales_price[3] THEN 1 ELSE 0 END",
    "CASE WHEN list_price <= q_list_price[2] THEN 1 ELSE 0 END",
    "CASE WHEN wholesale_cost <= q_wholesale_cost[2] THEN 1 ELSE 0 END",
    "CASE WHEN discount_amt = 0 THEN 1 ELSE 0 END",
    "CASE WHEN discount_amt <= q_discount_amt[2] THEN 1 ELSE 0 END",
    "CASE WHEN coupon_amt = 0 THEN 1 ELSE 0 END",
    "CASE WHEN coupon_amt <= q_coupon_amt[2] THEN 1 ELSE 0 END",
    "CASE WHEN tax_amt <= q_tax_amt[2] THEN 1 ELSE 0 END",
    "CASE WHEN i_current_price <= q_item_price[2] THEN 1 ELSE 0 END",
    "CASE WHEN cd_marital_status = 'M' THEN 1 ELSE 0 END",
    "CASE WHEN cd_marital_status = 'S' THEN 1 ELSE 0 END",
    "CASE WHEN cd_education_status IN ('College','4 yr Degree','Advanced Degree') THEN 1 ELSE 0 END",
    "CASE WHEN cd_credit_rating IN ('Excellent','High Risk') THEN 1 ELSE 0 END",
    "CASE WHEN cd_purchase_estimate <= q_purchase_estimate[2] THEN 1 ELSE 0 END",
    "CASE WHEN cd_dep_count = 0 THEN 1 ELSE 0 END",
    "CASE WHEN cd_dep_employed_count > 0 THEN 1 ELSE 0 END",
    "CASE WHEN cd_dep_college_count > 0 THEN 1 ELSE 0 END",
    "CASE WHEN hd_buy_potential = 'Unknown' THEN 1 ELSE 0 END",
    "CASE WHEN hd_buy_potential LIKE '%501%' OR hd_buy_potential LIKE '%1001%' THEN 1 ELSE 0 END",
    "CASE WHEN hd_dep_count = 0 THEN 1 ELSE 0 END",
    "CASE WHEN hd_vehicle_count = 0 THEN 1 ELSE 0 END",
    "CASE WHEN c_preferred_cust_flag = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN c_birth_year <= q_birth_year[2] THEN 1 ELSE 0 END",
    "CASE WHEN ca_location_type = 'single family' THEN 1 ELSE 0 END",
    "CASE WHEN ca_location_type = 'apartment' THEN 1 ELSE 0 END",
    "CASE WHEN ca_gmt_offset <= q_gmt[2] THEN 1 ELSE 0 END",
]

con.loop(
    """
WITH dist AS (
    SELECT {expr} AS grp,
           100.0 * SUM(net_paid) FILTER (WHERE gender='F') /
             (SELECT SUM(net_paid) FROM all_sales WHERE gender='F') AS F_pct,
           100.0 * SUM(net_paid) FILTER (WHERE gender='M') /
             (SELECT SUM(net_paid) FROM all_sales WHERE gender='M') AS M_pct
    FROM all_sales
    GROUP BY grp
), diffs AS (
    SELECT ABS(F_pct-M_pct) AS diff FROM dist
)
SELECT AVG(diff) AS avg_diff FROM diffs
""",
    prefix=prefix,
    expr=exprs,
    order_by=[("avg_diff", "desc")],
    top_k=0.12,
)
