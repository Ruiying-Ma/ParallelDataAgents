import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)

candidates = [
    "channel = 'store'",
    "channel = 'catalog'",
    "channel = 'web'",
    "category = 'Women'",
    "category = 'Men'",
    "category = 'Jewelry'",
    "category = 'Electronics'",
    "category = 'Home'",
    "category = 'Shoes'",
    "category = 'Sports'",
    "category = 'Children'",
    "category = 'Books'",
    "category IN ('Women','Jewelry','Shoes')",
    "category IN ('Men','Electronics','Sports')",
    "marital_status = 'M'",
    "marital_status IN ('M','S')",
    "marital_status IN ('D','W')",
    "education_status IN ('4 yr Degree','Advanced Degree')",
    "education_status IN ('College','4 yr Degree','Advanced Degree')",
    "education_status IN ('Primary','Secondary')",
    "credit_rating IN ('Good','Low Risk')",
    "credit_rating IN ('High Risk','Unknown')",
    "buy_potential IN ('5001-10000','>10000')",
    "buy_potential IN ('0-500','501-1000')",
    "location_type = 'single family'",
    "location_type = 'apartment'",
    "weekend = 'Y'",
    "holiday = 'Y'",
    "sale_dow IN (0,6)",
    "sale_month <= 6",
    "sale_month IN (11,12)",
    "sale_month IN (6,7,8)",
    "sale_dom <= 15",
    "sale_year <= 2000",
    "quantity <= 24",
    "quantity <= 48",
    "quantity > 73",
    "list_price <= 39.152125",
    "list_price <= 85.565207",
    "list_price > 130.02385",
    "sales_price <= 11.238875",
    "sales_price <= 33.464793",
    "sales_price > 67.26135",
    "discount_amt <= 0.425",
    "discount_amt <= 551.27438",
    "discount_amt > 2405.93135",
    "coupon_amt > 0",
    "current_price <= 2.1457",
    "current_price <= 4.383017",
    "current_price > 7.7486",
    "wholesale_cost <= 1.2695",
    "wholesale_cost <= 2.512851",
    "wholesale_cost > 4.42365",
    "purchase_estimate <= 2545",
    "purchase_estimate <= 5500",
    "purchase_estimate > 7932",
    "dep_count = 0",
    "dep_count >= 3",
    "dep_employed_count > 0",
    "dep_college_count > 0",
    "household_dep_count = 0",
    "household_dep_count >= 3",
    "vehicle_count = 0",
    "vehicle_count >= 3",
    "item_size IN ('small','petite')",
    "item_size IN ('large','extra large')",
    "promo_discount_active = 'Y'",
]

query = r"""
WITH all_sales AS (
    SELECT 'store' AS channel, ss.ss_net_paid::DOUBLE AS net_paid,
           ss.ss_quantity AS quantity, ss.ss_list_price::DOUBLE AS list_price,
           ss.ss_sales_price::DOUBLE AS sales_price,
           ss.ss_ext_discount_amt::DOUBLE AS discount_amt,
           ss.ss_coupon_amt::DOUBLE AS coupon_amt,
           cd.cd_gender AS gender, cd.cd_marital_status AS marital_status,
           cd.cd_education_status AS education_status,
           cd.cd_purchase_estimate AS purchase_estimate,
           cd.cd_credit_rating AS credit_rating, cd.cd_dep_count AS dep_count,
           cd.cd_dep_employed_count AS dep_employed_count,
           cd.cd_dep_college_count AS dep_college_count,
           hd.hd_buy_potential AS buy_potential, hd.hd_dep_count AS household_dep_count,
           hd.hd_vehicle_count AS vehicle_count,
           i.i_current_price::DOUBLE AS current_price,
           i.i_wholesale_cost::DOUBLE AS wholesale_cost, i.i_category AS category,
           i.i_size AS item_size, d.d_year AS sale_year, d.d_moy AS sale_month,
           d.d_dow AS sale_dow, d.d_dom AS sale_dom, d.d_holiday AS holiday,
           d.d_weekend AS weekend, p.p_discount_active AS promo_discount_active,
           ca.ca_location_type AS location_type
    FROM store_sales ss
    JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
    JOIN item i ON i.i_item_sk = ss.ss_item_sk
    JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
    JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
    UNION ALL
    SELECT 'catalog', cs.cs_net_paid::DOUBLE, cs.cs_quantity, cs.cs_list_price::DOUBLE,
           cs.cs_sales_price::DOUBLE, cs.cs_ext_discount_amt::DOUBLE, cs.cs_coupon_amt::DOUBLE,
           cd.cd_gender, cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate,
           cd.cd_credit_rating, cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
           hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
           i.i_current_price::DOUBLE, i.i_wholesale_cost::DOUBLE, i.i_category, i.i_size,
           d.d_year, d.d_moy, d.d_dow, d.d_dom, d.d_holiday, d.d_weekend,
           p.p_discount_active, ca.ca_location_type
    FROM catalog_sales cs
    JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
    JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
    JOIN item i ON i.i_item_sk = cs.cs_item_sk
    JOIN date_dim d ON d.d_date_sk = cs.cs_sold_date_sk
    LEFT JOIN promotion p ON p.p_promo_sk = cs.cs_promo_sk
    JOIN customer_address ca ON ca.ca_address_sk = cs.cs_bill_addr_sk
    UNION ALL
    SELECT 'web', ws.ws_net_paid::DOUBLE, ws.ws_quantity, ws.ws_list_price::DOUBLE,
           ws.ws_sales_price::DOUBLE, ws.ws_ext_discount_amt::DOUBLE, ws.ws_coupon_amt::DOUBLE,
           cd.cd_gender, cd.cd_marital_status, cd.cd_education_status, cd.cd_purchase_estimate,
           cd.cd_credit_rating, cd.cd_dep_count, cd.cd_dep_employed_count, cd.cd_dep_college_count,
           hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
           i.i_current_price::DOUBLE, i.i_wholesale_cost::DOUBLE, i.i_category, i.i_size,
           d.d_year, d.d_moy, d.d_dow, d.d_dom, d.d_holiday, d.d_weekend,
           p.p_discount_active, ca.ca_location_type
    FROM web_sales ws
    JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
    JOIN household_demographics hd ON hd.hd_demo_sk = ws.ws_bill_hdemo_sk
    JOIN item i ON i.i_item_sk = ws.ws_item_sk
    JOIN date_dim d ON d.d_date_sk = ws.ws_sold_date_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ws.ws_promo_sk
    JOIN customer_address ca ON ca.ca_address_sk = ws.ws_bill_addr_sk
), binned AS (
    SELECT gender, net_paid, ({candidate})::INTEGER AS attr
    FROM all_sales
    WHERE gender IN ('F','M') AND net_paid IS NOT NULL
), dist AS (
    SELECT attr,
           100.0 * SUM(net_paid) FILTER (WHERE gender='F') /
             (SELECT SUM(net_paid) FROM binned WHERE gender='F') AS f_pct,
           100.0 * SUM(net_paid) FILTER (WHERE gender='M') /
             (SELECT SUM(net_paid) FROM binned WHERE gender='M') AS m_pct
    FROM binned GROUP BY attr
)
SELECT AVG(ABS(f_pct-m_pct)) AS avg_diff, COUNT(*) AS group_count
FROM dist
"""

con.loop(
    query,
    candidate=candidates,
    top_k=0.10,
    order_by=[("avg_diff", "desc")],
)
