import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=4)

attributes = [
    "CASE WHEN channel = 'store' THEN 1 ELSE 0 END",
    "CASE WHEN channel = 'catalog' THEN 1 ELSE 0 END",
    "CASE WHEN category IN ('Women','Jewelry','Shoes') THEN 1 ELSE 0 END",
    "CASE WHEN category IN ('Men','Electronics','Sports') THEN 1 ELSE 0 END",
    "CASE WHEN category = 'Women' THEN 1 ELSE 0 END",
    "CASE WHEN category = 'Men' THEN 1 ELSE 0 END",
    "CASE WHEN category = 'Jewelry' THEN 1 ELSE 0 END",
    "CASE WHEN category = 'Electronics' THEN 1 ELSE 0 END",
    "CASE WHEN category = 'Home' THEN 1 ELSE 0 END",
    "CASE WHEN category = 'Shoes' THEN 1 ELSE 0 END",
    "CASE WHEN marital_status = 'M' THEN 1 ELSE 0 END",
    "CASE WHEN marital_status IN ('M','S') THEN 1 ELSE 0 END",
    "CASE WHEN marital_status IN ('D','W') THEN 1 ELSE 0 END",
    "CASE WHEN education_status IN ('4 yr Degree','Advanced Degree') THEN 1 ELSE 0 END",
    "CASE WHEN education_status IN ('College','4 yr Degree','Advanced Degree') THEN 1 ELSE 0 END",
    "CASE WHEN credit_rating IN ('Good','Low Risk') THEN 1 ELSE 0 END",
    "CASE WHEN buy_potential IN ('5001-10000','>10000') THEN 1 ELSE 0 END",
    "CASE WHEN buy_potential IN ('0-500','501-1000') THEN 1 ELSE 0 END",
    "CASE WHEN purchase_estimate <= 2545 THEN 1 ELSE 0 END",
    "CASE WHEN purchase_estimate <= 5500 THEN 1 ELSE 0 END",
    "CASE WHEN purchase_estimate > 7932 THEN 1 ELSE 0 END",
    "CASE WHEN dep_count = 0 THEN 1 ELSE 0 END",
    "CASE WHEN dep_count >= 3 THEN 1 ELSE 0 END",
    "CASE WHEN dep_employed_count > 0 THEN 1 ELSE 0 END",
    "CASE WHEN dep_college_count > 0 THEN 1 ELSE 0 END",
    "CASE WHEN household_dep_count = 0 THEN 1 ELSE 0 END",
    "CASE WHEN household_dep_count >= 3 THEN 1 ELSE 0 END",
    "CASE WHEN vehicle_count = 0 THEN 1 ELSE 0 END",
    "CASE WHEN vehicle_count >= 3 THEN 1 ELSE 0 END",
    "CASE WHEN weekend = 'Y' THEN 1 ELSE 0 END",
    "CASE WHEN sale_month <= 6 THEN 1 ELSE 0 END",
    "CASE WHEN sale_month IN (6,7,8) THEN 1 ELSE 0 END",
    "CASE WHEN sale_dom <= 15 THEN 1 ELSE 0 END",
    "CASE WHEN quantity <= 24 THEN 1 ELSE 0 END",
    "CASE WHEN quantity <= 48 THEN 1 ELSE 0 END",
    "CASE WHEN quantity > 73 THEN 1 ELSE 0 END",
    "CASE WHEN list_price <= 39.152125 THEN 1 ELSE 0 END",
    "CASE WHEN list_price <= 85.565207 THEN 1 ELSE 0 END",
    "CASE WHEN list_price > 130.02385 THEN 1 ELSE 0 END",
    "CASE WHEN sales_price <= 11.238875 THEN 1 ELSE 0 END",
    "CASE WHEN sales_price <= 33.464793 THEN 1 ELSE 0 END",
    "CASE WHEN sales_price > 67.26135 THEN 1 ELSE 0 END",
    "CASE WHEN discount_amt <= 0.425 THEN 1 ELSE 0 END",
    "CASE WHEN discount_amt <= 551.27438 THEN 1 ELSE 0 END",
    "CASE WHEN discount_amt > 2405.93135 THEN 1 ELSE 0 END",
    "CASE WHEN coupon_amt > 0 THEN 1 ELSE 0 END",
    "CASE WHEN current_price <= 4.25 THEN 1 ELSE 0 END",
    "CASE WHEN current_price <= 2.1457 THEN 1 ELSE 0 END",
    "CASE WHEN current_price > 7.7486 THEN 1 ELSE 0 END",
    "CASE WHEN wholesale_cost <= 2.512851 THEN 1 ELSE 0 END",
    "CASE WHEN wholesale_cost <= 1.2695 THEN 1 ELSE 0 END",
    "CASE WHEN wholesale_cost > 4.42365 THEN 1 ELSE 0 END",
    "CASE WHEN item_size IN ('small','petite') THEN 1 ELSE 0 END",
    "CASE WHEN item_size IN ('large','extra large') THEN 1 ELSE 0 END",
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
           i.i_size AS item_size, d.d_moy AS sale_month, d.d_dom AS sale_dom,
           d.d_weekend AS weekend
    FROM store_sales ss
    JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
    JOIN item i ON i.i_item_sk = ss.ss_item_sk
    JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    UNION ALL
    SELECT 'catalog', cs.cs_net_paid::DOUBLE, cs.cs_quantity,
           cs.cs_list_price::DOUBLE, cs.cs_sales_price::DOUBLE,
           cs.cs_ext_discount_amt::DOUBLE, cs.cs_coupon_amt::DOUBLE,
           cd.cd_gender, cd.cd_marital_status, cd.cd_education_status,
           cd.cd_purchase_estimate, cd.cd_credit_rating, cd.cd_dep_count,
           cd.cd_dep_employed_count, cd.cd_dep_college_count,
           hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
           i.i_current_price::DOUBLE, i.i_wholesale_cost::DOUBLE,
           i.i_category, i.i_size, d.d_moy, d.d_dom, d.d_weekend
    FROM catalog_sales cs
    JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
    JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
    JOIN item i ON i.i_item_sk = cs.cs_item_sk
    JOIN date_dim d ON d.d_date_sk = cs.cs_sold_date_sk
    UNION ALL
    SELECT 'web', ws.ws_net_paid::DOUBLE, ws.ws_quantity,
           ws.ws_list_price::DOUBLE, ws.ws_sales_price::DOUBLE,
           ws.ws_ext_discount_amt::DOUBLE, ws.ws_coupon_amt::DOUBLE,
           cd.cd_gender, cd.cd_marital_status, cd.cd_education_status,
           cd.cd_purchase_estimate, cd.cd_credit_rating, cd.cd_dep_count,
           cd.cd_dep_employed_count, cd.cd_dep_college_count,
           hd.hd_buy_potential, hd.hd_dep_count, hd.hd_vehicle_count,
           i.i_current_price::DOUBLE, i.i_wholesale_cost::DOUBLE,
           i.i_category, i.i_size, d.d_moy, d.d_dom, d.d_weekend
    FROM web_sales ws
    JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
    JOIN household_demographics hd ON hd.hd_demo_sk = ws.ws_bill_hdemo_sk
    JOIN item i ON i.i_item_sk = ws.ws_item_sk
    JOIN date_dim d ON d.d_date_sk = ws.ws_sold_date_sk
), binned AS (
    SELECT gender, net_paid, {attr_a} AS attr_a, {attr_b} AS attr_b
    FROM all_sales
    WHERE gender IN ('F','M') AND net_paid IS NOT NULL
), dist AS (
    SELECT attr_a, attr_b,
           SUM(net_paid) FILTER (WHERE gender='F') AS f_spend,
           SUM(net_paid) FILTER (WHERE gender='M') AS m_spend,
           100.0 * SUM(net_paid) FILTER (WHERE gender='F') /
             (SELECT SUM(net_paid) FROM binned WHERE gender='F') AS f_pct,
           100.0 * SUM(net_paid) FILTER (WHERE gender='M') /
             (SELECT SUM(net_paid) FROM binned WHERE gender='M') AS m_pct
    FROM binned GROUP BY attr_a, attr_b
)
SELECT CASE WHEN COUNT(*) = 4 AND COUNT(f_spend) = 4 AND COUNT(m_spend) = 4
            THEN AVG(ABS(f_pct-m_pct)) ELSE 0 END AS avg_diff,
       COUNT(*) AS group_count
FROM dist
"""

con.loop(
    query,
    attr_a=attributes,
    attr_b=attributes,
    where=lambda attr_a, attr_b: attr_a != attr_b,
    distinct=True,
    top_k=0.01,
    order_by=[("avg_diff", "desc")],
)
